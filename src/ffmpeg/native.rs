//! Optional in-process native FFmpeg backend using maintained `ac-ffmpeg` bindings
//! (`libavformat`, `libavcodec`, `libavutil`, `libswresample`, `libswscale`).
//!
//! All blocking C library work is isolated on Tokio's blocking thread pool via
//! [`tokio::task::spawn_blocking`], bounded by an explicit concurrency semaphore
//! whose [`tokio::sync::OwnedSemaphorePermit`] is moved into the worker until
//! actual worker exit. If an async caller times out, cancels, or drops its
//! future, cooperative cancellation is signalled immediately while the permit
//! and any owned staging directory remain held by the worker until it exits.
//! Non-interruptible C calls inside `libav*` finish at the next cooperative
//! boundary and cannot be forcibly killed without risking memory corruption.
//! Every FFmpeg context (`Demuxer`, `Muxer`, decoders, encoders, resamplers,
//! scalers, packets, frames) is RAII-owned and released automatically on drop.
//!
//! # Parity with the CLI [`crate::ffmpeg::Ffmpeg`] backend
//! - Implemented in-process (never spawns `ffmpeg`/`ffprobe`):
//!   - [`crate::ffmpeg::native::NativeFfmpeg::probe`] (container, duration, stream indices, codecs, kinds,
//!     dimensions, pixel format, sample rate, channels, channel layout, bitrate)
//!   - [`crate::ffmpeg::native::NativeFfmpeg::demux_summary`] (in-process packet demuxing)
//!   - [`crate::ffmpeg::native::NativeFfmpeg::pcm`] (in-process demux -> audio decode -> `libswresample` -> `s16le` PCM)
//!   - [`crate::ffmpeg::native::NativeFfmpeg::decode_video_frames`] (in-process demux -> video decode -> optional `libswscale` RGB24 scaling)
//!   - [`crate::ffmpeg::native::NativeFfmpeg::remux`] (in-process container remux with atomic no-replace publication)
//!   - [`crate::ffmpeg::native::NativeFfmpeg::transcode_audio`] (in-process audio decode -> resample -> encode -> mux with atomic publication)
//! - Explicit parity gaps (kept on the CLI [`crate::ffmpeg::Ffmpeg`] backend):
//!   - Stream `language`, `profile`, `hdr` color signaling, and rational `frame_rate`
//!     are not exposed by `ac-ffmpeg 0.19.0`'s safe `Stream` wrapper and remain `None`
//!     in [`crate::ffmpeg::native::NativeFfmpeg::probe`] (never fabricated).
//!   - RTP network egress, hardware acceleration probing, and live bridge streaming
//!     remain owned by [`crate::ffmpeg::Ffmpeg`].
use crate::core::{CancellationToken, Error, MediaTrack, Metadata, Result};
use crate::ffmpeg::{
    AudioCodec, Container, absolute_output, ensure_destination_missing, local_input,
};
use ac_ffmpeg::{
    codec::{
        Decoder, Encoder,
        audio::{AudioDecoder, AudioEncoder, AudioResampler, ChannelLayout, SampleFormat},
        video::{PixelFormat, VideoDecoder, VideoFrameScaler},
    },
    format::{
        demuxer::Demuxer,
        io::IO,
        muxer::{Muxer, OutputFormat},
    },
};
use std::{
    fs::File,
    path::Path,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Resource limits for the in-process native FFmpeg backend.
#[derive(Debug, Clone)]
pub struct NativeConfig {
    /// Maximum concurrent blocking native jobs.
    pub max_jobs: usize,
    /// Per-operation timeout.
    pub timeout: Duration,
    /// Maximum in-memory output bytes (for PCM / decoded video frames).
    pub max_output_bytes: usize,
    /// Maximum demuxed packets processed per operation to bound malicious inputs.
    pub max_packets: usize,
}

impl Default for NativeConfig {
    fn default() -> Self {
        Self {
            max_jobs: 4,
            timeout: Duration::from_secs(30),
            max_output_bytes: 16 * 1024 * 1024,
            max_packets: 200_000,
        }
    }
}

/// Component-local resource observations for [`NativeFfmpeg`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NativeResourceSnapshot {
    /// Configured maximum concurrent jobs.
    pub configured_job_limit: usize,
    /// Currently admitted jobs holding a semaphore permit (including workers finishing after timeout/drop).
    pub admitted_jobs: usize,
    /// Blocking worker closures currently executing on Tokio's blocking pool.
    pub active_workers: u64,
    /// Total native jobs started.
    pub started: u64,
    /// Total native jobs completed successfully.
    pub completed: u64,
    /// Total native jobs terminated by cancellation.
    pub cancelled: u64,
    /// Total native jobs terminated by timeout.
    pub timed_out: u64,
    /// Total native jobs whose caller future was dropped before completion.
    pub abandoned: u64,
    /// Total native jobs that returned an error.
    pub failed: u64,
}

#[derive(Default)]
struct NativeResources {
    active_workers: AtomicU64,
    started: AtomicU64,
    completed: AtomicU64,
    cancelled: AtomicU64,
    timed_out: AtomicU64,
    abandoned: AtomicU64,
    failed: AtomicU64,
}

struct WorkerGuard {
    resources: Arc<NativeResources>,
    _permit: OwnedSemaphorePermit,
}

impl WorkerGuard {
    fn new(resources: Arc<NativeResources>, permit: OwnedSemaphorePermit) -> Self {
        resources.active_workers.fetch_add(1, Ordering::AcqRel);
        Self {
            resources,
            _permit: permit,
        }
    }
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.resources.active_workers.fetch_sub(1, Ordering::AcqRel);
        // `_permit` drops immediately after this, guaranteeing active_workers
        // reaches 0 before a waiting caller can acquire the permit.
    }
}

struct CallerDropGuard {
    cancel: CancellationToken,
    resources: Arc<NativeResources>,
    armed: bool,
}

impl CallerDropGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CallerDropGuard {
    fn drop(&mut self) {
        if self.armed {
            self.cancel.cancel();
            self.resources.abandoned.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Parameters for in-process audio transcoding via [`NativeFfmpeg::transcode_audio`].
#[derive(Debug, Clone, Copy)]
pub struct AudioTranscodeOptions {
    /// Target audio codec.
    pub codec: AudioCodec,
    /// Target output container.
    pub container: Container,
    /// Target sample rate in Hz (1..=192_000).
    pub sample_rate: u32,
    /// Target channel count (1 or 2).
    pub channels: u8,
}

/// Summary statistics from an in-process demux, remux, or transcode operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DemuxStats {
    /// Total packets processed.
    pub packets: u64,
    /// Total packet payload bytes processed.
    pub bytes: u64,
    /// Video packets processed.
    pub video_packets: u64,
    /// Audio packets processed.
    pub audio_packets: u64,
}

/// A decoded (and optionally scaled) RGB24 video frame produced in-process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedVideoFrame {
    /// Output frame width in pixels.
    pub width: u32,
    /// Output frame height in pixels.
    pub height: u32,
    /// Packed RGB24 pixel bytes (`width * height * 3` when contiguous).
    pub rgb24: Vec<u8>,
}

/// In-process native FFmpeg backend sharing bounded job admission across clones.
#[derive(Clone)]
pub struct NativeFfmpeg {
    config: NativeConfig,
    permits: Arc<Semaphore>,
    resources: Arc<NativeResources>,
}

impl NativeFfmpeg {
    /// Validate configuration and construct the in-process native backend.
    pub fn new(config: NativeConfig) -> Result<Self> {
        if config.max_jobs == 0
            || config.max_jobs > Semaphore::MAX_PERMITS
            || config.timeout.is_zero()
            || config.max_output_bytes == 0
            || config.max_packets == 0
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
        {
            return Err(Error::Invalid(
                "native FFmpeg limits must be positive".into(),
            ));
        }
        Ok(Self {
            permits: Arc::new(Semaphore::new(config.max_jobs)),
            resources: Arc::new(NativeResources::default()),
            config,
        })
    }

    /// Snapshot current native backend admission and outcome counters.
    pub fn resources(&self) -> NativeResourceSnapshot {
        NativeResourceSnapshot {
            configured_job_limit: self.config.max_jobs,
            admitted_jobs: self
                .config
                .max_jobs
                .saturating_sub(self.permits.available_permits()),
            active_workers: self.resources.active_workers.load(Ordering::Acquire),
            started: self.resources.started.load(Ordering::Relaxed),
            completed: self.resources.completed.load(Ordering::Relaxed),
            cancelled: self.resources.cancelled.load(Ordering::Relaxed),
            timed_out: self.resources.timed_out.load(Ordering::Relaxed),
            abandoned: self.resources.abandoned.load(Ordering::Relaxed),
            failed: self.resources.failed.load(Ordering::Relaxed),
        }
    }

    async fn admit(&self, cancel: &CancellationToken) -> Result<OwnedSemaphorePermit> {
        tokio::select! { biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            permit = Arc::clone(&self.permits).acquire_owned() => {
                permit.map_err(|_| Error::Exhausted("native FFmpeg jobs"))
            }
        }
    }

    async fn run_blocking<T, F>(&self, cancel: &CancellationToken, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(CancellationToken) -> Result<T> + Send + 'static,
    {
        let permit = match self.admit(cancel).await {
            Ok(permit) => permit,
            Err(Error::Cancelled) => {
                self.resources.cancelled.fetch_add(1, Ordering::Relaxed);
                return Err(Error::Cancelled);
            }
            Err(err) => return Err(err),
        };
        if cancel.is_cancelled() {
            drop(permit);
            self.resources.cancelled.fetch_add(1, Ordering::Relaxed);
            return Err(Error::Cancelled);
        }
        self.resources.started.fetch_add(1, Ordering::Relaxed);
        let child_cancel = cancel.child_token();
        let worker_cancel = child_cancel.clone();
        let worker_resources = Arc::clone(&self.resources);
        let mut drop_guard = CallerDropGuard {
            cancel: child_cancel.clone(),
            resources: Arc::clone(&self.resources),
            armed: true,
        };
        // Move the OwnedSemaphorePermit into the blocking worker so the concurrency
        // slot is never released early on timeout, cancellation, or dropped caller future.
        let handle = tokio::task::spawn_blocking(move || {
            let _guard = WorkerGuard::new(worker_resources, permit);
            work(worker_cancel)
        });
        let result = crate::core::bounded(cancel, self.config.timeout, async move {
            handle.await.map_err(|_| Error::Task)?
        })
        .await;
        drop_guard.disarm();
        if result.is_err() {
            child_cancel.cancel();
        }
        match &result {
            Ok(_) => {
                self.resources.completed.fetch_add(1, Ordering::Relaxed);
            }
            Err(Error::Cancelled) => {
                self.resources.cancelled.fetch_add(1, Ordering::Relaxed);
            }
            Err(Error::Timeout) => {
                self.resources.timed_out.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                self.resources.failed.fetch_add(1, Ordering::Relaxed);
            }
        }
        result
    }

    /// Probe container and stream metadata directly in-process via `libavformat`.
    ///
    /// Never invokes `ffprobe`. Populates container name, finite nonnegative duration,
    /// stream index, codec, kind, video dimensions, pixel format, audio sample rate,
    /// channels, channel layout, and bitrate. Stream language, codec profile, HDR
    /// signaling, and rational frame rate remain `None` (not exposed by `ac-ffmpeg 0.19.0`).
    pub async fn probe(&self, input: &Path, cancel: &CancellationToken) -> Result<Metadata> {
        let path = local_input(input).await?;
        self.run_blocking(cancel, move |token| probe_sync(&path, &token))
            .await
    }

    /// Demux all packets of a local media file in-process via `libavformat`,
    /// enforcing `max_packets` and cooperative cancellation on every packet.
    pub async fn demux_summary(
        &self,
        input: &Path,
        cancel: &CancellationToken,
    ) -> Result<DemuxStats> {
        let path = local_input(input).await?;
        let max_packets = self.config.max_packets;
        self.run_blocking(cancel, move |token| {
            demux_summary_sync(&path, max_packets, &token)
        })
        .await
    }

    /// Decode a bounded signed 16-bit little-endian interleaved PCM excerpt in-process
    /// via `libavformat` + `libavcodec` + `libswresample`.
    pub async fn pcm(
        &self,
        input: &Path,
        duration: Duration,
        channels: u8,
        sample_rate: u32,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        if duration.is_zero()
            || channels == 0
            || channels > 8
            || sample_rate == 0
            || sample_rate > 384_000
        {
            return Err(Error::Invalid("invalid PCM configuration".into()));
        }
        let path = local_input(input).await?;
        let max_bytes = self.config.max_output_bytes;
        let max_packets = self.config.max_packets;
        self.run_blocking(cancel, move |token| {
            pcm_sync(
                &path,
                duration,
                channels,
                sample_rate,
                max_bytes,
                max_packets,
                &token,
            )
        })
        .await
    }

    /// Decode up to `max_frames` video frames in-process via `libavcodec`, optionally
    /// scaling to `target_width` (preserving aspect ratio) in RGB24 via `libswscale`.
    pub async fn decode_video_frames(
        &self,
        input: &Path,
        max_frames: usize,
        target_width: Option<u32>,
        cancel: &CancellationToken,
    ) -> Result<Vec<DecodedVideoFrame>> {
        if max_frames == 0 || max_frames > 120 {
            return Err(Error::Invalid(
                "max_frames must be between 1 and 120".into(),
            ));
        }
        if target_width == Some(0) {
            return Err(Error::Invalid("target_width must be positive".into()));
        }
        let path = local_input(input).await?;
        let max_bytes = self.config.max_output_bytes;
        let max_packets = self.config.max_packets;
        self.run_blocking(cancel, move |token| {
            decode_video_frames_sync(
                &path,
                max_frames,
                target_width,
                max_bytes,
                max_packets,
                &token,
            )
        })
        .await
    }

    /// Remux a local media file into a new container in-process via `libavformat`,
    /// publishing atomically without overwriting an existing destination.
    ///
    /// Staging creation, atomic hard-link publication, and staging cleanup all execute
    /// under worker ownership while holding the concurrency permit, preventing late
    /// publication or premature staging removal on timeout, cancellation, or drop.
    pub async fn remux(
        &self,
        input: &Path,
        output: &Path,
        container: Container,
        cancel: &CancellationToken,
    ) -> Result<DemuxStats> {
        let input = local_input(input).await?;
        let output = absolute_output(output).await?;
        ensure_destination_missing(&output).await?;
        let parent = output
            .parent()
            .ok_or_else(|| Error::Invalid("output needs a parent directory".into()))?;
        let name = output
            .file_name()
            .ok_or_else(|| Error::Invalid("output needs a file name".into()))?
            .to_os_string();
        let parent = tokio::fs::canonicalize(parent).await?;
        let destination = parent.join(name);
        let max_packets = self.config.max_packets;
        let format_name = container.name().to_string();

        self.run_blocking(cancel, move |token| {
            run_staged_worker(&parent, &destination, &token, |staged_file, token| {
                remux_sync(&input, staged_file, &format_name, max_packets, token)
            })
        })
        .await
    }

    /// Transcode the first audio stream of a local file in-process via
    /// `libavformat` -> `AudioDecoder` -> `AudioResampler` -> `AudioEncoder` -> `Muxer`,
    /// publishing atomically without overwriting an existing destination.
    ///
    /// Staging creation, atomic hard-link publication, and staging cleanup all execute
    /// under worker ownership while holding the concurrency permit, preventing late
    /// publication or premature staging removal on timeout, cancellation, or drop.
    pub async fn transcode_audio(
        &self,
        input: &Path,
        output: &Path,
        options: AudioTranscodeOptions,
        cancel: &CancellationToken,
    ) -> Result<DemuxStats> {
        if matches!(options.codec, AudioCodec::Copy) {
            return self.remux(input, output, options.container, cancel).await;
        }
        if options.channels == 0
            || options.channels > 2
            || options.sample_rate == 0
            || options.sample_rate > 192_000
        {
            return Err(Error::Invalid("invalid audio transcode parameters".into()));
        }
        let input = local_input(input).await?;
        let output = absolute_output(output).await?;
        ensure_destination_missing(&output).await?;
        let parent = output
            .parent()
            .ok_or_else(|| Error::Invalid("output needs a parent directory".into()))?;
        let name = output
            .file_name()
            .ok_or_else(|| Error::Invalid("output needs a file name".into()))?
            .to_os_string();
        let parent = tokio::fs::canonicalize(parent).await?;
        let destination = parent.join(name);
        let max_packets = self.config.max_packets;
        let codec_name = options.codec.name().to_string();
        let format_name = options.container.name().to_string();
        let sample_rate = options.sample_rate;
        let channels = options.channels;

        self.run_blocking(cancel, move |token| {
            run_staged_worker(&parent, &destination, &token, |staged_file, token| {
                transcode_audio_sync(
                    &input,
                    staged_file,
                    &codec_name,
                    &format_name,
                    sample_rate,
                    channels,
                    max_packets,
                    token,
                )
            })
        })
        .await
    }
}

fn run_staged_worker<T, F>(
    parent: &Path,
    destination: &Path,
    cancel: &CancellationToken,
    work: F,
) -> Result<T>
where
    F: FnOnce(&Path, &CancellationToken) -> Result<T>,
{
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    match std::fs::symlink_metadata(destination) {
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "conversion destination already exists",
            )
            .into());
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    let staging = tempfile::Builder::new()
        .prefix(".streamforge-rs-native-")
        .tempdir_in(parent)
        .map_err(Error::Io)?;
    let staged_file = staging.path().join("output");
    let work_result = work(&staged_file, cancel);
    let publish_result = match work_result {
        Ok(stats) => {
            if cancel.is_cancelled() {
                Err(Error::Cancelled)
            } else {
                std::fs::hard_link(&staged_file, destination)
                    .map_err(Error::Io)
                    .map(|()| stats)
            }
        }
        Err(err) => Err(err),
    };
    let close_result = staging.close().map_err(Error::Io);
    match (publish_result, close_result) {
        (Ok(stats), Ok(())) => Ok(stats),
        (Err(err), _) => Err(err),
        (Ok(_), Err(close_err)) => Err(close_err),
    }
}

fn open_demuxer(path: &Path) -> Result<ac_ffmpeg::format::demuxer::DemuxerWithStreamInfo<File>> {
    let file = File::open(path).map_err(Error::Io)?;
    let io = IO::from_seekable_read_stream(file);
    let demuxer = Demuxer::builder()
        .build(io)
        .map_err(|e| Error::Provider(format!("native demuxer open failed: {e}")))?
        .find_stream_info(None)
        .map_err(|(_, e)| Error::Invalid(format!("native probe failed: {e}")))?;
    Ok(demuxer)
}

fn probe_sync(path: &Path, cancel: &CancellationToken) -> Result<Metadata> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let demuxer = open_demuxer(path)?;
    let input_format = demuxer.input_format();
    let container_name = input_format.name().trim();
    let container = (!container_name.is_empty()).then(|| container_name.to_string());

    let mut max_duration: Option<Duration> = None;
    let mut tracks = Vec::new();

    for (idx, stream) in demuxer.streams().iter().enumerate() {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(secs) = stream.duration().as_f32()
            && secs.is_finite()
            && secs >= 0.0
            && let Ok(dur) = Duration::try_from_secs_f32(secs)
        {
            max_duration = Some(max_duration.map_or(dur, |prev| prev.max(dur)));
        }

        let params = stream.codec_parameters();
        let codec = params.decoder_name().map(str::to_owned);
        let index = u32::try_from(idx).unwrap_or(u32::MAX);

        if let Some(video) = params.as_video_codec_parameters() {
            let width = u32::try_from(video.width()).ok().filter(|&w| w > 0);
            let height = u32::try_from(video.height()).ok().filter(|&h| h > 0);
            let pix_name = video.pixel_format().name().trim();
            let pixel_format = (!pix_name.is_empty()).then(|| pix_name.to_string());
            let bitrate = Some(video.bit_rate()).filter(|&b| b > 0);
            tracks.push(MediaTrack {
                index,
                codec,
                kind: "video".into(),
                width,
                height,
                bitrate,
                pixel_format,
                ..MediaTrack::default()
            });
        } else if let Some(audio) = params.as_audio_codec_parameters() {
            let sample_rate = Some(audio.sample_rate()).filter(|&r| r > 0);
            let layout = audio.channel_layout();
            let channels = u16::try_from(layout.channels()).ok().filter(|&c| c > 0);
            let channel_layout = match channels {
                Some(1) => Some("mono".into()),
                Some(2) => Some("stereo".into()),
                _ => None,
            };
            let bitrate = Some(audio.bit_rate()).filter(|&b| b > 0);
            tracks.push(MediaTrack {
                index,
                codec,
                kind: "audio".into(),
                sample_rate,
                channels,
                bitrate,
                channel_layout,
                ..MediaTrack::default()
            });
        } else if params.is_subtitle_codec() {
            tracks.push(MediaTrack {
                index,
                codec,
                kind: "subtitle".into(),
                ..MediaTrack::default()
            });
        } else {
            tracks.push(MediaTrack {
                index,
                codec,
                kind: "unknown".into(),
                ..MediaTrack::default()
            });
        }
    }

    if tracks.is_empty() {
        return Err(Error::Invalid("input contains no streams".into()));
    }

    Ok(Metadata {
        container,
        duration: max_duration,
        tracks,
    })
}

fn demux_summary_sync(
    path: &Path,
    max_packets: usize,
    cancel: &CancellationToken,
) -> Result<DemuxStats> {
    let mut demuxer = open_demuxer(path)?;
    let stream_kinds: Vec<u8> = demuxer
        .streams()
        .iter()
        .map(|s| {
            let p = s.codec_parameters();
            if p.is_video_codec() {
                1
            } else if p.is_audio_codec() {
                2
            } else {
                0
            }
        })
        .collect();

    let mut stats = DemuxStats::default();
    while let Some(packet) = demuxer
        .take()
        .map_err(|e| Error::Provider(format!("native demux failed: {e}")))?
    {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if stats.packets as usize >= max_packets {
            return Err(Error::Exhausted("native demux packet limit"));
        }
        stats.packets += 1;
        stats.bytes = stats.bytes.saturating_add(packet.data().len() as u64);
        match stream_kinds.get(packet.stream_index()).copied() {
            Some(1) => stats.video_packets += 1,
            Some(2) => stats.audio_packets += 1,
            _ => {}
        }
    }
    Ok(stats)
}

fn target_channel_layout(channels: u8) -> Result<ChannelLayout> {
    ChannelLayout::from_channels(u32::from(channels))
        .ok_or_else(|| Error::Invalid(format!("unsupported channel count {channels}")))
}

fn pcm_sync(
    path: &Path,
    duration: Duration,
    channels: u8,
    sample_rate: u32,
    max_bytes: usize,
    max_packets: usize,
    cancel: &CancellationToken,
) -> Result<Vec<u8>> {
    let mut demuxer = open_demuxer(path)?;
    let (audio_idx, stream) = demuxer
        .streams()
        .iter()
        .enumerate()
        .find(|(_, s)| s.codec_parameters().is_audio_codec())
        .ok_or_else(|| Error::Invalid("input contains no audio stream".into()))?;
    let mut decoder = AudioDecoder::from_stream(stream)
        .map_err(|e| Error::Provider(format!("native audio decoder init failed: {e}")))?
        .build()
        .map_err(|e| Error::Provider(format!("native audio decoder open failed: {e}")))?;

    let src_params = decoder.codec_parameters();
    let dst_layout = target_channel_layout(channels)?;
    let dst_format = SampleFormat::from_str("s16")
        .map_err(|_| Error::Invalid("s16 sample format unavailable".into()))?;
    let mut resampler = AudioResampler::builder()
        .source_channel_layout(src_params.channel_layout().to_owned())
        .source_sample_format(src_params.sample_format())
        .source_sample_rate(src_params.sample_rate())
        .target_channel_layout(dst_layout)
        .target_sample_format(dst_format)
        .target_sample_rate(sample_rate)
        .build()
        .map_err(|e| Error::Provider(format!("native audio resampler init failed: {e}")))?;

    let frame_bytes = usize::from(channels) * 2;
    let target_frames = ((duration.as_secs_f64() * f64::from(sample_rate)).ceil() as u64)
        .min((max_bytes / frame_bytes) as u64) as usize;
    let target_bytes = target_frames.saturating_mul(frame_bytes).min(max_bytes);
    let mut out = Vec::with_capacity(target_bytes.min(64 * 1024));
    let mut packets = 0usize;

    let drain_resampler = |resampler: &mut AudioResampler, out: &mut Vec<u8>| -> Result<bool> {
        while let Some(resampled) = resampler
            .take()
            .map_err(|e| Error::Provider(format!("native resample failed: {e}")))?
        {
            if let Some(plane) = resampled.planes().first() {
                let data = plane.data();
                let remaining = target_bytes.saturating_sub(out.len());
                let take = data.len().min(remaining);
                let aligned = take - (take % frame_bytes);
                out.extend_from_slice(&data[..aligned]);
                if out.len() >= target_bytes {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    };

    'demux: while let Some(packet) = demuxer
        .take()
        .map_err(|e| Error::Provider(format!("native demux failed: {e}")))?
    {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        packets += 1;
        if packets > max_packets {
            return Err(Error::Exhausted("native demux packet limit"));
        }
        if packet.stream_index() != audio_idx {
            continue;
        }
        decoder
            .push(packet)
            .map_err(|e| Error::Provider(format!("native audio decode push failed: {e}")))?;
        while let Some(frame) = decoder
            .take()
            .map_err(|e| Error::Provider(format!("native audio decode take failed: {e}")))?
        {
            resampler
                .push(frame)
                .map_err(|e| Error::Provider(format!("native resample push failed: {e}")))?;
            if drain_resampler(&mut resampler, &mut out)? {
                break 'demux;
            }
        }
    }

    if out.len() < target_bytes && !cancel.is_cancelled() {
        decoder
            .flush()
            .map_err(|e| Error::Provider(format!("native audio decoder flush failed: {e}")))?;
        while let Some(frame) = decoder
            .take()
            .map_err(|e| Error::Provider(format!("native audio decode flush take failed: {e}")))?
        {
            resampler
                .push(frame)
                .map_err(|e| Error::Provider(format!("native resample push failed: {e}")))?;
            if drain_resampler(&mut resampler, &mut out)? {
                break;
            }
        }
        resampler
            .flush()
            .map_err(|e| Error::Provider(format!("native resampler flush failed: {e}")))?;
        let _ = drain_resampler(&mut resampler, &mut out)?;
    }

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let aligned_len = out.len() - (out.len() % frame_bytes);
    out.truncate(aligned_len);
    Ok(out)
}

fn decode_video_frames_sync(
    path: &Path,
    max_frames: usize,
    target_width: Option<u32>,
    max_bytes: usize,
    max_packets: usize,
    cancel: &CancellationToken,
) -> Result<Vec<DecodedVideoFrame>> {
    let mut demuxer = open_demuxer(path)?;
    let (video_idx, stream) = demuxer
        .streams()
        .iter()
        .enumerate()
        .find(|(_, s)| s.codec_parameters().is_video_codec())
        .ok_or_else(|| Error::Invalid("input contains no video stream".into()))?;
    let mut decoder = VideoDecoder::from_stream(stream)
        .map_err(|e| Error::Provider(format!("native video decoder init failed: {e}")))?
        .build()
        .map_err(|e| Error::Provider(format!("native video decoder open failed: {e}")))?;

    let src_params = decoder.codec_parameters();
    let src_w = src_params.width();
    let src_h = src_params.height();
    if src_w == 0 || src_h == 0 {
        return Err(Error::Invalid("video stream has zero dimensions".into()));
    }
    let dst_w = target_width.map_or(src_w, |w| w as usize);
    let dst_h = if dst_w == src_w {
        src_h
    } else {
        ((src_h as u64 * dst_w as u64) / src_w as u64).max(1) as usize
    };
    let rgb24_fmt = PixelFormat::from_str("rgb24")
        .map_err(|_| Error::Invalid("rgb24 pixel format unavailable".into()))?;
    let mut scaler = VideoFrameScaler::builder()
        .source_pixel_format(src_params.pixel_format())
        .source_width(src_w)
        .source_height(src_h)
        .target_pixel_format(rgb24_fmt)
        .target_width(dst_w)
        .target_height(dst_h)
        .build()
        .map_err(|e| Error::Provider(format!("native video scaler init failed: {e}")))?;

    let mut frames = Vec::new();
    let mut total_bytes = 0usize;
    let mut packets = 0usize;

    let handle_frame = |frame,
                        scaler: &mut VideoFrameScaler,
                        frames: &mut Vec<DecodedVideoFrame>,
                        total_bytes: &mut usize|
     -> Result<bool> {
        let scaled = scaler
            .scale(&frame)
            .map_err(|e| Error::Provider(format!("native video scale failed: {e}")))?;
        let planes = scaled.planes();
        let plane = planes
            .first()
            .ok_or_else(|| Error::Invalid("scaled frame missing RGB24 plane".into()))?;
        let stride = plane.line_size();
        let row_bytes = dst_w * 3;
        let frame_bytes = row_bytes
            .checked_mul(dst_h)
            .ok_or(Error::Exhausted("decoded video frame size"))?;
        *total_bytes = total_bytes
            .checked_add(frame_bytes)
            .filter(|&b| b <= max_bytes)
            .ok_or(Error::Exhausted("native video output bytes"))?;
        let mut rgb24 = Vec::with_capacity(frame_bytes);
        let raw = plane.data();
        for row in 0..dst_h {
            let start = row * stride;
            let end = start + row_bytes;
            if end > raw.len() {
                return Err(Error::Invalid("scaled frame plane truncated".into()));
            }
            rgb24.extend_from_slice(&raw[start..end]);
        }
        frames.push(DecodedVideoFrame {
            width: dst_w as u32,
            height: dst_h as u32,
            rgb24,
        });
        Ok(frames.len() >= max_frames)
    };

    'demux: while let Some(packet) = demuxer
        .take()
        .map_err(|e| Error::Provider(format!("native demux failed: {e}")))?
    {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        packets += 1;
        if packets > max_packets {
            return Err(Error::Exhausted("native demux packet limit"));
        }
        if packet.stream_index() != video_idx {
            continue;
        }
        decoder
            .push(packet)
            .map_err(|e| Error::Provider(format!("native video decode push failed: {e}")))?;
        while let Some(frame) = decoder
            .take()
            .map_err(|e| Error::Provider(format!("native video decode take failed: {e}")))?
        {
            if handle_frame(frame, &mut scaler, &mut frames, &mut total_bytes)? {
                break 'demux;
            }
        }
    }

    if frames.len() < max_frames && !cancel.is_cancelled() {
        decoder
            .flush()
            .map_err(|e| Error::Provider(format!("native video decoder flush failed: {e}")))?;
        while let Some(frame) = decoder
            .take()
            .map_err(|e| Error::Provider(format!("native video decode flush take failed: {e}")))?
        {
            if handle_frame(frame, &mut scaler, &mut frames, &mut total_bytes)? {
                break;
            }
        }
    }

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(frames)
}

fn remux_sync(
    input: &Path,
    staged_output: &Path,
    format_name: &str,
    max_packets: usize,
    cancel: &CancellationToken,
) -> Result<DemuxStats> {
    let mut demuxer = open_demuxer(input)?;
    let out_file = File::create(staged_output).map_err(Error::Io)?;
    let out_io = IO::from_seekable_write_stream(out_file);
    let output_format = OutputFormat::find_by_name(format_name)
        .ok_or_else(|| Error::Invalid(format!("unknown output format '{format_name}'")))?;

    let mut muxer_builder = Muxer::builder();
    let mut stream_kinds = Vec::new();
    for stream in demuxer.streams() {
        let params = stream.codec_parameters();
        stream_kinds.push(if params.is_video_codec() {
            1u8
        } else if params.is_audio_codec() {
            2u8
        } else {
            0u8
        });
        muxer_builder
            .add_stream(&params)
            .map_err(|e| Error::Provider(format!("native muxer add_stream failed: {e}")))?;
    }
    let mut muxer = muxer_builder
        .interleaved(true)
        .build(out_io, output_format)
        .map_err(|e| Error::Provider(format!("native muxer init failed: {e}")))?;

    let mut stats = DemuxStats::default();
    while let Some(packet) = demuxer
        .take()
        .map_err(|e| Error::Provider(format!("native demux failed: {e}")))?
    {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if stats.packets as usize >= max_packets {
            return Err(Error::Exhausted("native remux packet limit"));
        }
        let idx = packet.stream_index();
        let len = packet.data().len() as u64;
        muxer
            .push(packet)
            .map_err(|e| Error::Provider(format!("native muxer write failed: {e}")))?;
        stats.packets += 1;
        stats.bytes = stats.bytes.saturating_add(len);
        match stream_kinds.get(idx).copied() {
            Some(1) => stats.video_packets += 1,
            Some(2) => stats.audio_packets += 1,
            _ => {}
        }
    }
    muxer
        .flush()
        .map_err(|e| Error::Provider(format!("native muxer flush failed: {e}")))?;
    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn transcode_audio_sync(
    input: &Path,
    staged_output: &Path,
    codec_name: &str,
    format_name: &str,
    sample_rate: u32,
    channels: u8,
    max_packets: usize,
    cancel: &CancellationToken,
) -> Result<DemuxStats> {
    let mut demuxer = open_demuxer(input)?;
    let (audio_idx, stream) = demuxer
        .streams()
        .iter()
        .enumerate()
        .find(|(_, s)| s.codec_parameters().is_audio_codec())
        .ok_or_else(|| Error::Invalid("input contains no audio stream".into()))?;
    let mut decoder = AudioDecoder::from_stream(stream)
        .map_err(|e| Error::Provider(format!("native audio decoder init failed: {e}")))?
        .build()
        .map_err(|e| Error::Provider(format!("native audio decoder open failed: {e}")))?;

    let dst_layout = target_channel_layout(channels)?;
    let enc_sample_fmt = match codec_name {
        "aac" => SampleFormat::from_str("fltp"),
        "libopus" | "pcm_s16le" => SampleFormat::from_str("s16"),
        _ => SampleFormat::from_str("fltp"),
    }
    .map_err(|_| Error::Invalid("encoder sample format unavailable".into()))?;

    let mut encoder = AudioEncoder::builder(codec_name)
        .map_err(|e| {
            Error::Provider(format!(
                "native audio encoder '{codec_name}' init failed: {e}"
            ))
        })?
        .sample_rate(sample_rate)
        .channel_layout(dst_layout.clone())
        .sample_format(enc_sample_fmt)
        .build()
        .map_err(|e| Error::Provider(format!("native audio encoder open failed: {e}")))?;

    let enc_params = encoder.codec_parameters();
    let src_params = decoder.codec_parameters();
    let mut resampler = AudioResampler::builder()
        .source_channel_layout(src_params.channel_layout().to_owned())
        .source_sample_format(src_params.sample_format())
        .source_sample_rate(src_params.sample_rate())
        .target_channel_layout(dst_layout)
        .target_sample_format(enc_sample_fmt)
        .target_sample_rate(sample_rate)
        .target_frame_samples(encoder.samples_per_frame())
        .build()
        .map_err(|e| Error::Provider(format!("native audio resampler init failed: {e}")))?;

    let out_file = File::create(staged_output).map_err(Error::Io)?;
    let out_io = IO::from_seekable_write_stream(out_file);
    let output_format = OutputFormat::find_by_name(format_name)
        .ok_or_else(|| Error::Invalid(format!("unknown output format '{format_name}'")))?;
    let mut muxer_builder = Muxer::builder();
    let out_stream_idx = muxer_builder
        .add_stream(&enc_params.into())
        .map_err(|e| Error::Provider(format!("native muxer add_stream failed: {e}")))?;
    let mut muxer = muxer_builder
        .interleaved(true)
        .build(out_io, output_format)
        .map_err(|e| Error::Provider(format!("native muxer init failed: {e}")))?;

    let mut stats = DemuxStats::default();
    let mut in_packets = 0usize;

    let drain_encoder = |encoder: &mut AudioEncoder,
                         muxer: &mut Muxer<File>,
                         stats: &mut DemuxStats|
     -> Result<()> {
        while let Some(packet) = encoder
            .take()
            .map_err(|e| Error::Provider(format!("native audio encode take failed: {e}")))?
        {
            let len = packet.data().len() as u64;
            let packet = packet.with_stream_index(out_stream_idx);
            muxer
                .push(packet)
                .map_err(|e| Error::Provider(format!("native muxer write failed: {e}")))?;
            stats.packets += 1;
            stats.audio_packets += 1;
            stats.bytes = stats.bytes.saturating_add(len);
        }
        Ok(())
    };

    while let Some(packet) = demuxer
        .take()
        .map_err(|e| Error::Provider(format!("native demux failed: {e}")))?
    {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        in_packets += 1;
        if in_packets > max_packets {
            return Err(Error::Exhausted("native transcode packet limit"));
        }
        if packet.stream_index() != audio_idx {
            continue;
        }
        decoder
            .push(packet)
            .map_err(|e| Error::Provider(format!("native audio decode push failed: {e}")))?;
        while let Some(frame) = decoder
            .take()
            .map_err(|e| Error::Provider(format!("native audio decode take failed: {e}")))?
        {
            resampler
                .push(frame)
                .map_err(|e| Error::Provider(format!("native resample push failed: {e}")))?;
            while let Some(resampled) = resampler
                .take()
                .map_err(|e| Error::Provider(format!("native resample take failed: {e}")))?
            {
                encoder.push(resampled).map_err(|e| {
                    Error::Provider(format!("native audio encode push failed: {e}"))
                })?;
                drain_encoder(&mut encoder, &mut muxer, &mut stats)?;
            }
        }
    }

    decoder
        .flush()
        .map_err(|e| Error::Provider(format!("native audio decoder flush failed: {e}")))?;
    while let Some(frame) = decoder
        .take()
        .map_err(|e| Error::Provider(format!("native audio decode flush take failed: {e}")))?
    {
        resampler
            .push(frame)
            .map_err(|e| Error::Provider(format!("native resample push failed: {e}")))?;
        while let Some(resampled) = resampler
            .take()
            .map_err(|e| Error::Provider(format!("native resample take failed: {e}")))?
        {
            encoder
                .push(resampled)
                .map_err(|e| Error::Provider(format!("native audio encode push failed: {e}")))?;
            drain_encoder(&mut encoder, &mut muxer, &mut stats)?;
        }
    }
    resampler
        .flush()
        .map_err(|e| Error::Provider(format!("native resampler flush failed: {e}")))?;
    while let Some(resampled) = resampler
        .take()
        .map_err(|e| Error::Provider(format!("native resample flush take failed: {e}")))?
    {
        encoder
            .push(resampled)
            .map_err(|e| Error::Provider(format!("native audio encode push failed: {e}")))?;
        drain_encoder(&mut encoder, &mut muxer, &mut stats)?;
    }
    encoder
        .flush()
        .map_err(|e| Error::Provider(format!("native audio encoder flush failed: {e}")))?;
    drain_encoder(&mut encoder, &mut muxer, &mut stats)?;
    muxer
        .flush()
        .map_err(|e| Error::Provider(format!("native muxer flush failed: {e}")))?;
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[tokio::test]
    async fn timeout_retains_permit_until_blocking_worker_exits_under_max_jobs_one() {
        let native = NativeFfmpeg::new(NativeConfig {
            max_jobs: 1,
            timeout: Duration::from_millis(40),
            ..Default::default()
        })
        .unwrap();

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (cancelled_tx, cancelled_rx) = tokio::sync::oneshot::channel();

        let cancel = CancellationToken::new();
        let first = native
            .run_blocking(&cancel, move |token| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                let _ = cancelled_tx.send(token.is_cancelled());
                Ok(())
            })
            .await;
        assert!(matches!(first, Err(Error::Timeout)));
        entered_rx.await.unwrap();

        // Worker is still running: permit MUST remain held and active_workers == 1.
        let snap = native.resources();
        assert_eq!(snap.admitted_jobs, 1);
        assert_eq!(snap.active_workers, 1);
        assert_eq!(snap.timed_out, 1);

        // A second caller cannot enter while worker 1 holds the sole slot.
        let cancel2 = CancellationToken::new();
        let blocked = tokio::time::timeout(
            Duration::from_millis(30),
            native.run_blocking(&cancel2, |_| Ok(42u32)),
        )
        .await;
        assert!(blocked.is_err(), "second job must wait while worker 1 runs");

        // Release worker 1 and confirm cooperative cancellation was signalled.
        release_tx.send(()).unwrap();
        assert!(cancelled_rx.await.unwrap());

        for _ in 0..100 {
            if native.resources().admitted_jobs == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let snap = native.resources();
        assert_eq!(snap.admitted_jobs, 0);
        assert_eq!(snap.active_workers, 0);

        // Now a subsequent job succeeds cleanly.
        let second = native
            .run_blocking(&CancellationToken::new(), |_| Ok(99u32))
            .await
            .unwrap();
        assert_eq!(second, 99);
        assert_eq!(native.resources().completed, 1);
    }

    #[tokio::test]
    async fn abandoned_future_signals_cancellation_holds_permit_and_prevents_late_publication() {
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("late-output.mkv");
        let parent = dir.path().to_path_buf();
        let dest_for_worker = destination.clone();

        let native = NativeFfmpeg::new(NativeConfig {
            max_jobs: 1,
            timeout: Duration::from_secs(10),
            ..Default::default()
        })
        .unwrap();

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (worker_done_tx, worker_done_rx) = tokio::sync::oneshot::channel();

        let cancel = CancellationToken::new();
        // Drive future until worker enters, then drop/abandon it by exiting the block.
        {
            let fut = native.run_blocking(&cancel, move |token| {
                let res = run_staged_worker(&parent, &dest_for_worker, &token, |staged, _t| {
                    std::fs::write(staged, b"staged-payload").map_err(Error::Io)?;
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                    Ok(())
                });
                let _ = worker_done_tx.send(res.is_err());
                res
            });
            tokio::pin!(fut);
            let entered = tokio::select! {
                _ = &mut fut => false,
                res = entered_rx => res.is_ok(),
            };
            assert!(entered);
        }

        let snap = native.resources();
        assert_eq!(snap.abandoned, 1);
        assert_eq!(snap.admitted_jobs, 1);
        assert_eq!(snap.active_workers, 1);

        // Let worker finish: it must see cancellation, skip hard_link, clean staging, and release permit.
        release_tx.send(()).unwrap();
        assert!(worker_done_rx.await.unwrap());

        for _ in 0..100 {
            if native.resources().admitted_jobs == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !destination.exists(),
            "abandoned job must never publish late"
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "staging directory must be cleaned up by worker"
        );
        let snap = native.resources();
        assert_eq!(snap.admitted_jobs, 0);
        assert_eq!(snap.active_workers, 0);
    }
}
