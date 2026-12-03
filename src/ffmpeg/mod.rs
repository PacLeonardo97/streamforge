//! External FFmpeg/FFprobe operations with bounded pipes and explicit child reaping.
//! Inputs in this API are local files. Network sources should be opened through
//! a policy-enforcing provider/bridge before being passed to a media pipeline.
use crate::core::{CancellationToken, Error, MediaTrack, Metadata, Result};
use serde::Deserialize;
use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::Semaphore,
};

/// Limits and executable paths. Clones copy configuration; Ffmpeg clones share admission.
#[derive(Clone)]
pub struct Config {
    /// FFmpeg executable; passed directly to the OS, without a shell.
    pub ffmpeg: PathBuf,
    /// FFprobe executable.
    pub ffprobe: PathBuf,
    /// Maximum time for each operation, including pipe draining.
    pub timeout: Duration,
    /// Maximum captured stdout bytes.
    pub stdout_bytes: usize,
    /// Maximum captured stderr bytes. Overflow terminates the operation.
    pub stderr_bytes: usize,
    /// Maximum concurrent children.
    pub processes: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            ffmpeg: "ffmpeg".into(),
            ffprobe: "ffprobe".into(),
            timeout: Duration::from_secs(30),
            stdout_bytes: 4 * 1024 * 1024,
            stderr_bytes: 64 * 1024,
            processes: 2,
        }
    }
}
/// Process owner. Dropped operation futures request OS child termination via
/// kill-on-drop; await operations for guaranteed direct-child reaping.
#[derive(Clone)]
pub struct Ffmpeg {
    config: Config,
    permits: Arc<Semaphore>,
}
/// A successful bounded process result. Diagnostics are deliberately not returned.
pub struct Output {
    /// Captured stdout, bounded by configuration.
    pub stdout: Vec<u8>,
}
async fn capture(mut reader: impl AsyncRead + Unpin, limit: usize) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = [0u8; 8192];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(output);
        }
        if count > limit.saturating_sub(output.len()) {
            return Err(Error::Exhausted("subprocess output"));
        }
        output.extend_from_slice(&buffer[..count]);
    }
}
impl Ffmpeg {
    /// Validate configuration and create a shared process pool. No processes start.
    pub fn new(config: Config) -> Result<Self> {
        if config.processes == 0
            || config.processes > Semaphore::MAX_PERMITS
            || config.stdout_bytes == 0
            || config.stderr_bytes == 0
            || config.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
        {
            return Err(Error::Invalid("process limits must be positive".into()));
        }
        Ok(Self {
            permits: Arc::new(Semaphore::new(config.processes)),
            config,
        })
    }
    async fn run(
        &self,
        program: &OsStr,
        args: &[OsString],
        cancel: &CancellationToken,
    ) -> Result<Output> {
        let _permit = tokio::select! {biased;()=cancel.cancelled()=>return Err(Error::Cancelled),p=self.permits.acquire()=>p.map_err(|_|Error::Exhausted("process pool"))?};
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdout = child.stdout.take().ok_or(Error::Task)?;
        let stderr = child.stderr.take().ok_or(Error::Task)?;
        let operation = async {
            let (stdout, _stderr, status) = tokio::try_join!(
                capture(stdout, self.config.stdout_bytes),
                capture(stderr, self.config.stderr_bytes),
                async { child.wait().await.map_err(Error::Io) }
            )?;
            if !status.success() {
                return Err(Error::Provider(format!(
                    "media subprocess exited with {status}"
                )));
            }
            Ok(Output { stdout })
        };
        let result = tokio::select! {biased;()=cancel.cancelled()=>Err(Error::Cancelled),r=tokio::time::timeout(self.config.timeout,operation)=>r.map_err(|_|Error::Timeout).and_then(|r|r)};
        if result.is_err() {
            let _ = child.kill().await;
            child.wait().await?;
        }
        result
    }
    /// Probe all streams and container metadata. Rejects missing binaries, invalid
    /// media, output overflow, timeout and cancellation. Never invents duration.
    pub async fn probe(&self, input: &Path, cancel: &CancellationToken) -> Result<Metadata> {
        let input = local_input(input).await?;
        let mut args = words(&[
            "-v",
            "error",
            "-protocol_whitelist",
            "file,pipe",
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
            "-show_streams",
            "-show_format",
            "-of",
            "json",
        ]);
        args.push(input.into_os_string());
        let output = self
            .run(self.config.ffprobe.as_os_str(), &args, cancel)
            .await?;
        let probe: Probe = serde_json::from_slice(&output.stdout)
            .map_err(|_| Error::Invalid("invalid probe metadata".into()))?;
        if probe.streams.is_empty() {
            return Err(Error::Invalid("input contains no streams".into()));
        }
        let duration = probe
            .format
            .as_ref()
            .and_then(|f| f.duration.as_ref())
            .and_then(|d| d.parse::<f64>().ok())
            .filter(|d| d.is_finite() && *d >= 0.0)
            .and_then(|d| Duration::try_from_secs_f64(d).ok());
        Ok(Metadata {
            container: probe.format.and_then(|f| f.format_name),
            duration,
            tracks: probe
                .streams
                .into_iter()
                .map(|s| MediaTrack {
                    index: s.index,
                    codec: s.codec_name,
                    kind: s.codec_type.unwrap_or_else(|| "unknown".into()),
                    width: s.width,
                    height: s.height,
                    sample_rate: s.sample_rate.and_then(|r| r.parse().ok()),
                    channels: s.channels,
                })
                .collect(),
        })
    }
    /// Transcode/remux a local file into a new consumer-owned output. Existing
    /// output files are rejected by FFmpeg. Partial output remains on failure so
    /// the library never deletes consumer data. Seek uses an input byte-seekable file.
    pub async fn convert(
        &self,
        input: &Path,
        output: &Path,
        options: &Encode,
        cancel: &CancellationToken,
    ) -> Result<()> {
        options.validate()?;
        let input = local_input(input).await?;
        let mut args = words(&[
            "-hide_banner",
            "-v",
            "error",
            "-nostdin",
            "-n",
            "-protocol_whitelist",
            "file,pipe",
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
        ]);
        if let Some(seek) = options.seek {
            args.extend(words(&["-ss", &seek.as_secs_f64().to_string()]));
        }
        args.push("-i".into());
        args.push(input.into_os_string());
        if let Some(duration) = options.duration {
            args.extend(words(&["-t", &duration.as_secs_f64().to_string()]));
        }
        args.extend(words(&[
            "-c:v",
            options.video.name(),
            "-c:a",
            options.audio.name(),
        ]));
        if let Some(threads) = options.threads {
            args.extend(words(&["-threads", &threads.to_string()]));
        }
        if let Some(bitrate) = options.video_bitrate {
            args.extend(words(&["-b:v", &bitrate.to_string()]));
        }
        if let Some(volume) = options.volume {
            args.extend(words(&["-af", &format!("volume={volume}")]));
        }
        args.extend(words(&["-f", options.container.name()]));
        args.push(absolute_output(output)?.into_os_string());
        self.run(self.config.ffmpeg.as_os_str(), &args, cancel)
            .await
            .map(|_| ())
    }
    /// Generate a single PNG thumbnail at a configured position, bounded in memory.
    pub async fn thumbnail(
        &self,
        input: &Path,
        position: Duration,
        width: u16,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        if width == 0 {
            return Err(Error::Invalid("thumbnail width must be positive".into()));
        }
        let input = local_input(input).await?;
        let mut args = words(&[
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            "file,pipe",
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
            "-ss",
            &position.as_secs_f64().to_string(),
            "-i",
        ]);
        args.push(input.into_os_string());
        args.extend(words(&[
            "-frames:v",
            "1",
            "-vf",
            &format!("scale={width}:-1"),
            "-c:v",
            "png",
            "-f",
            "image2pipe",
            "pipe:1",
        ]));
        let output = self
            .run(self.config.ffmpeg.as_os_str(), &args, cancel)
            .await?;
        if !output.stdout.starts_with(b"\x89PNG\r\n\x1a\n") {
            return Err(Error::Invalid("thumbnail has no PNG frame".into()));
        }
        Ok(output.stdout)
    }
    /// Decode a bounded PCM excerpt as signed little-endian 16-bit interleaved samples.
    ///
    /// `duration` is a bounded upper limit, not a padded exact output length:
    /// - Short inputs terminate at EOF without silent padding.
    /// - Uncompressed zero-delay inputs (such as PCM WAV) of at least `duration`
    ///   produce exact frame counts (`duration * sample_rate`).
    /// - Compressed codecs with pre-skip or codec delay (such as Opus in WebM) may
    ///   yield fewer frames than `duration * sample_rate` depending on container
    ///   timestamps and FFmpeg build behavior.
    /// - Returned bytes are guaranteed to be frame-aligned (`len % (channels * 2) == 0`).
    ///
    /// Duration, channel count and sample rate determine allocation; `stdout_bytes`
    /// remains enforced independently. This is an excerpt API, not an unbounded stream.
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
            || sample_rate > 384000
        {
            return Err(Error::Invalid("invalid PCM configuration".into()));
        }
        let input = local_input(input).await?;
        let mut args = words(&[
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            "file,pipe",
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
            "-i",
        ]);
        args.push(input.into_os_string());
        args.extend(words(&[
            "-t",
            &duration.as_secs_f64().to_string(),
            "-vn",
            "-ac",
            &channels.to_string(),
            "-ar",
            &sample_rate.to_string(),
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
        ]));
        let output = self
            .run(self.config.ffmpeg.as_os_str(), &args, cancel)
            .await?;
        let frame_bytes = usize::from(channels) * 2;
        if !output.stdout.len().is_multiple_of(frame_bytes) {
            return Err(Error::Invalid("PCM output is not frame-aligned".into()));
        }
        Ok(output.stdout)
    }
    /// List compiled accelerators. This inventory does not claim device usability.
    pub async fn compiled_accelerators(&self, cancel: &CancellationToken) -> Result<Vec<String>> {
        let o = self
            .run(
                self.config.ffmpeg.as_os_str(),
                &words(&["-hide_banner", "-hwaccels"]),
                cancel,
            )
            .await?;
        Ok(String::from_utf8_lossy(&o.stdout)
            .lines()
            .skip(1)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect())
    }
}
fn words(args: &[&str]) -> Vec<OsString> {
    args.iter().map(OsString::from).collect()
}
async fn local_input(path: &Path) -> Result<PathBuf> {
    let p = tokio::fs::canonicalize(path).await?;
    if !tokio::fs::metadata(&p).await?.is_file() {
        return Err(Error::Invalid("input must be a regular file".into()));
    }
    Ok(p)
}
fn absolute_output(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_owned())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}
/// Video encoder selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoCodec {
    /// Copy encoded video.
    Copy,
    /// Software VP8.
    Vp8,
    /// Software H.264, if libx264 is installed.
    H264,
}
impl VideoCodec {
    fn name(self) -> &'static str {
        match self {
            Self::Copy => "copy",
            Self::Vp8 => "libvpx",
            Self::H264 => "libx264",
        }
    }
}
/// Audio encoder selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioCodec {
    /// Copy encoded audio.
    Copy,
    /// Software Opus.
    Opus,
    /// Native FFmpeg AAC.
    Aac,
}
impl AudioCodec {
    fn name(self) -> &'static str {
        match self {
            Self::Copy => "copy",
            Self::Opus => "libopus",
            Self::Aac => "aac",
        }
    }
}
/// Explicit output container.
#[derive(Debug, Clone, Copy)]
pub enum Container {
    /// VP8/Opus.
    Webm,
    /// H.264/AAC.
    Mp4,
    /// Flexible container; actual codec compatibility is checked by FFmpeg.
    Matroska,
}
impl Container {
    fn name(self) -> &'static str {
        match self {
            Self::Webm => "webm",
            Self::Mp4 => "mp4",
            Self::Matroska => "matroska",
        }
    }
}
/// Typed conversion policy. Defaults are not imposed on the consumer.
pub struct Encode {
    /// Video encoder or stream copy.
    pub video: VideoCodec,
    /// Audio encoder or stream copy.
    pub audio: AudioCodec,
    /// Output container.
    pub container: Container,
    /// Optional seek into the local file.
    pub seek: Option<Duration>,
    /// Optional duration of the output.
    pub duration: Option<Duration>,
    /// Optional encoder thread count, positive when supplied.
    pub threads: Option<u16>,
    /// Optional video bitrate in bits per second.
    pub video_bitrate: Option<u32>,
    /// Optional finite nonnegative audio gain. Incompatible with audio copy.
    pub volume: Option<f32>,
}
impl Encode {
    fn validate(&self) -> Result<()> {
        if self.threads == Some(0)
            || self.video_bitrate == Some(0)
            || self.duration.is_some_and(|d| d.is_zero())
            || self.volume.is_some_and(|v| !v.is_finite() || v < 0.0)
            || self.volume.is_some() && self.audio == AudioCodec::Copy
        {
            return Err(Error::Invalid("invalid encode options".into()));
        }
        if matches!(self.container, Container::Webm)
            && (self.video == VideoCodec::H264 || self.audio == AudioCodec::Aac)
            || matches!(self.container, Container::Mp4)
                && (self.video == VideoCodec::Vp8 || self.audio == AudioCodec::Opus)
        {
            return Err(Error::Invalid(
                "codec incompatible with container policy".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Deserialize)]
struct Probe {
    #[serde(default)]
    streams: Vec<ProbeStream>,
    format: Option<ProbeFormat>,
}
#[derive(Deserialize)]
struct ProbeFormat {
    format_name: Option<String>,
    duration: Option<String>,
}
#[derive(Deserialize)]
struct ProbeStream {
    index: u32,
    codec_name: Option<String>,
    codec_type: Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    sample_rate: Option<String>,
    channels: Option<u16>,
}

/// One RTP destination. This is explicit consumer-controlled network egress.
/// RTP uses UDP: packet loss is possible and there is no delivery acknowledgement.
pub struct RtpTarget {
    /// Literal socket destination; DNS and URL protocols are not accepted.
    pub address: std::net::SocketAddr,
    /// Negotiated dynamic payload type, in 96..=127.
    pub payload_type: u8,
}
/// Local-file RTP encoding policy. At least one track must be selected.
pub struct RtpEncode {
    /// Optional VP8 video destination.
    pub video: Option<RtpTarget>,
    /// Optional Opus audio destination.
    pub audio: Option<RtpTarget>,
    /// Optional input seek; supported because this API requires a local regular file.
    pub seek: Option<Duration>,
    /// Optional segment duration, positive when supplied.
    pub duration: Option<Duration>,
    /// Optional finite nonnegative audio gain.
    pub volume: Option<f32>,
    /// Explicit encoder thread budget, positive.
    pub threads: u16,
    /// VP8 target bitrate in bits/second, positive.
    pub video_bitrate: u32,
    /// Read at input rate instead of encoding as fast as possible.
    pub realtime: bool,
}
impl Ffmpeg {
    /// Emit real VP8/Opus RTP from a local file until EOF, duration, cancellation
    /// or configured process timeout. Cancellation kills and reaps the child.
    /// Receivers own RTP/RTCP handling; no playback controls are implied by UDP.
    pub async fn rtp(
        &self,
        input: &Path,
        options: &RtpEncode,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if options.video.is_none() && options.audio.is_none()
            || options.threads == 0
            || options.video_bitrate == 0
            || options.duration.is_some_and(|d| d.is_zero())
            || options.volume.is_some_and(|v| !v.is_finite() || v < 0.0)
        {
            return Err(Error::Invalid("invalid RTP encode options".into()));
        }
        for target in [options.video.as_ref(), options.audio.as_ref()]
            .into_iter()
            .flatten()
        {
            if !(96..=127).contains(&target.payload_type) || target.address.port() == 0 {
                return Err(Error::Invalid("invalid RTP target".into()));
            }
        }
        let input = local_input(input).await?;
        let mut args = words(&[
            "-hide_banner",
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            "file,pipe,udp,rtp",
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
        ]);
        if options.realtime {
            args.push("-re".into());
        }
        if let Some(seek) = options.seek {
            args.extend(words(&["-ss", &seek.as_secs_f64().to_string()]));
        }
        args.push("-i".into());
        args.push(input.into_os_string());
        for (target, video) in [
            (options.video.as_ref(), true),
            (options.audio.as_ref(), false),
        ] {
            if let Some(target) = target {
                if let Some(duration) = options.duration {
                    args.extend(words(&["-t", &duration.as_secs_f64().to_string()]));
                }
                if video {
                    args.extend(words(&[
                        "-map",
                        "0:v:0",
                        "-an",
                        "-c:v",
                        "libvpx",
                        "-deadline",
                        "realtime",
                        "-lag-in-frames",
                        "0",
                        "-auto-alt-ref",
                        "0",
                        "-b:v",
                        &options.video_bitrate.to_string(),
                    ]));
                } else {
                    args.extend(words(&[
                        "-map", "0:a:0", "-vn", "-c:a", "libopus", "-ar", "48000", "-ac", "2",
                    ]));
                    if let Some(volume) = options.volume {
                        args.extend(words(&["-af", &format!("volume={volume}")]));
                    }
                }
                args.extend(words(&[
                    "-threads",
                    &options.threads.to_string(),
                    "-payload_type",
                    &target.payload_type.to_string(),
                    "-f",
                    "rtp",
                    &format!("rtp://{}?pkt_size=1200", target.address),
                ]));
            }
        }
        self.run(self.config.ffmpeg.as_os_str(), &args, cancel)
            .await
            .map(|_| ())
    }
}
