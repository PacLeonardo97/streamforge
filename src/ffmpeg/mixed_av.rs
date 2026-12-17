//! Supervised mixed video (VP8 RTP) and live-gain audio (PCM -> Opus RTP) FFmpeg session.
//!
//! Owns the loopback RTP sockets, both FFmpeg subprocesses, bounded PCM pipe draining,
//! live per-frame gain scaling, and deterministic A/V pacing.

use std::{
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UdpSocket,
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::{Notify, mpsc},
    task::JoinHandle,
};

use super::{Ffmpeg, opus_stream::GainFn};
use crate::{Error, Result};

/// Input source for a mixed video/audio RTP session.
#[derive(Debug, Clone)]
pub enum MixedAvInput {
    /// Local media file on disk.
    LocalFile(PathBuf),
    /// Loopback HTTP Range bridge URL (`http://127.0.0.1:...`).
    LoopbackUrl(String),
    /// External sequential byte stream fed via `MixedAvSession::take_stdin`.
    Pipe,
}

/// Configuration for a mixed VP8-RTP + Opus-RTP FFmpeg segment.
#[derive(Debug, Clone)]
pub struct MixedAvConfig {
    /// Target maximum video width (pixels).
    pub width: u32,
    /// Target maximum video height (pixels).
    pub height: u32,
    /// Target video frame rate (frames per second).
    pub fps: u32,
    /// Target video bitrate (kilobits per second).
    pub video_bitrate_kbps: u32,
    /// Target Opus audio bitrate (kilobits per second).
    pub audio_bitrate_kbps: u32,
    /// Encoder thread count (`1..=2`).
    pub threads: u16,
    /// Starting seek offset in seconds (`>= 0.0`).
    pub seek_secs: f64,
    /// Optional hardware video encoder name (e.g., `"vp8_v4l2m2m"`).
    pub hardware_encoder: Option<String>,
    /// Optional hardware decoder `(accelerator, output_format)` pair.
    pub hardware_decoder: Option<(String, String)>,
}

impl Default for MixedAvConfig {
    fn default() -> Self {
        Self {
            width: 1280,
            height: 720,
            fps: 24,
            video_bitrate_kbps: 1500,
            audio_bitrate_kbps: 96,
            threads: 2,
            seek_secs: 0.0,
            hardware_encoder: None,
            hardware_decoder: None,
        }
    }
}

/// Paced RTP packet delivered by a running [`MixedAvSession`].
#[derive(Debug)]
pub enum MixedAvPacket {
    /// Paced VP8 video RTP packet with segment-relative elapsed media time.
    Video {
        /// Raw RTP packet bytes.
        bytes: Vec<u8>,
        /// Elapsed media time relative to the first video RTP timestamp.
        elapsed: Duration,
    },
    /// Opus audio RTP packet.
    Audio {
        /// Raw RTP packet bytes.
        bytes: Vec<u8>,
    },
}

/// Non-blocking status poll of a [`MixedAvSession`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MixedAvOutcome {
    /// Subprocesses are still running.
    Running,
    /// Both source and audio encoders exited cleanly.
    Completed,
    /// One of the subprocesses failed with a bounded error summary.
    Failed(String),
}

/// Owns the loopback RTP sockets, FFmpeg subprocesses and background tasks for one A/V segment.
pub struct MixedAvSession {
    source: Child,
    audio: Child,
    source_stdin: Option<ChildStdin>,
    packets: mpsc::Receiver<MixedAvPacket>,
    tasks: Vec<JoinHandle<()>>,
    pcm_task: JoinHandle<()>,
    stopped: Arc<AtomicBool>,
    errors: Arc<Mutex<String>>,
}

impl Drop for MixedAvSession {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.pcm_task.abort();
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl MixedAvSession {
    /// Take the source FFmpeg `stdin` when started with [`MixedAvInput::Pipe`].
    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.source_stdin.take()
    }

    /// Receive the next paced video or audio RTP packet, or `None` when the segment ends.
    pub async fn recv_packet(&mut self) -> Option<MixedAvPacket> {
        self.packets.recv().await
    }

    /// Append an external error message (e.g., from an external downloader) to the bounded error log.
    pub fn record_error(&self, message: &str) {
        append_error(&self.errors, message);
    }

    /// Poll whether the underlying FFmpeg subprocesses are still running, completed, or failed.
    pub fn try_outcome(&mut self) -> Result<MixedAvOutcome> {
        if let Some(status) = self.source.try_wait()? {
            if !status.success() {
                return Ok(MixedAvOutcome::Failed(self.error_or("FFmpeg video failed")));
            }
            if self.pcm_task.is_finished()
                && let Some(audio_status) = self.audio.try_wait()?
            {
                return Ok(if audio_status.success() {
                    MixedAvOutcome::Completed
                } else {
                    MixedAvOutcome::Failed(self.error_or("FFmpeg Opus failed"))
                });
            }
        }
        if let Some(audio_status) = self.audio.try_wait()?
            && !audio_status.success()
        {
            return Ok(MixedAvOutcome::Failed(
                self.error_or("Opus encoder terminated"),
            ));
        }
        Ok(MixedAvOutcome::Running)
    }

    /// Stop all tasks, kill and reap both FFmpeg subprocesses, and release owned loopback sockets.
    pub async fn shutdown(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.source_stdin.take();
        self.pcm_task.abort();
        for task in &self.tasks {
            task.abort();
        }
        let _ = self.source.kill().await;
        let _ = self.source.wait().await;
        let _ = self.audio.kill().await;
        let _ = self.audio.wait().await;
        let _ = (&mut self.pcm_task).await;
        for task in &mut self.tasks {
            let _ = task.await;
        }
    }

    fn error_or(&self, fallback: &str) -> String {
        let errors = self
            .errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if errors.is_empty() {
            fallback.to_owned()
        } else {
            errors.clone()
        }
    }
}

impl Ffmpeg {
    /// Start a supervised mixed VP8-RTP + live-gain PCM->Opus-RTP session.
    pub async fn spawn_mixed_av_rtp(
        &self,
        input: MixedAvInput,
        config: MixedAvConfig,
        gain: GainFn,
    ) -> Result<MixedAvSession> {
        if config.width == 0
            || config.height == 0
            || config.fps == 0
            || config.video_bitrate_kbps == 0
            || config.audio_bitrate_kbps == 0
            || !config.seek_secs.is_finite()
            || config.seek_secs < 0.0
        {
            return Err(Error::Invalid("invalid mixed A/V configuration".into()));
        }

        let (input_arg, piped) = match &input {
            MixedAvInput::LocalFile(path) => (path.to_string_lossy().into_owned(), false),
            MixedAvInput::LoopbackUrl(url) => {
                if !url.starts_with("http://127.0.0.1:") {
                    return Err(Error::Invalid(
                        "mixed A/V URL must be a loopback HTTP bridge".into(),
                    ));
                }
                (url.clone(), false)
            }
            MixedAvInput::Pipe => ("pipe:0".to_owned(), true),
        };

        let video_sock = UdpSocket::bind("127.0.0.1:0").await?;
        let audio_sock = UdpSocket::bind("127.0.0.1:0").await?;
        let video_port = video_sock.local_addr()?.port();
        let audio_port = audio_sock.local_addr()?.port();

        let source_args = build_source_args(&input_arg, piped, video_port, &config);
        let mut audio = spawn_audio_rtp_encoder(&self.config.ffmpeg, audio_port, &config)?;
        let mut source = Command::new(&self.config.ffmpeg)
            .args(source_args)
            .stdin(if piped { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .inspect_err(|_| {
                let _ = audio.start_kill();
            })?;

        let errors = Arc::new(Mutex::new(String::new()));
        let stopped = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        if let Some(stderr) = source.stderr.take() {
            tasks.push(drain_errors(stderr, Arc::clone(&errors)));
        }
        if let Some(stderr) = audio.stderr.take() {
            tasks.push(drain_errors(stderr, Arc::clone(&errors)));
        }

        let (pkt_tx, pkt_rx) = mpsc::channel::<MixedAvPacket>(128);
        let clock = Arc::new(VideoClock::default());

        tasks.push(forward_video_rtp(
            video_sock,
            pkt_tx.clone(),
            Arc::clone(&stopped),
            Arc::clone(&clock),
        ));
        tasks.push(forward_audio_rtp(audio_sock, pkt_tx, Arc::clone(&stopped)));

        let pcm = source.stdout.take().ok_or(Error::Task)?;
        let audio_stdin = audio.stdin.take().ok_or(Error::Task)?;
        let pcm_task = transmit_pcm(pcm, audio_stdin, gain, clock, Arc::clone(&errors));
        let source_stdin = source.stdin.take();

        Ok(MixedAvSession {
            source,
            audio,
            source_stdin,
            packets: pkt_rx,
            tasks,
            pcm_task,
            stopped,
            errors,
        })
    }
}

fn spawn_audio_rtp_encoder(
    ffmpeg: &std::path::Path,
    port: u16,
    config: &MixedAvConfig,
) -> Result<Child> {
    let bitrate = format!("{}k", config.audio_bitrate_kbps);
    let target = format!("rtp://127.0.0.1:{port}?pkt_size=1200");
    Command::new(ffmpeg)
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-probesize",
            "32",
            "-analyzeduration",
            "0",
            "-f",
            "s16le",
            "-ar",
            "48000",
            "-ac",
            "2",
            "-i",
            "pipe:0",
            "-c:a",
            "libopus",
            "-threads",
            "1",
            "-b:a",
            &bitrate,
            "-vbr",
            "off",
            "-frame_duration",
            "20",
            "-application",
            "audio",
            "-payload_type",
            "111",
            "-flush_packets",
            "1",
            "-f",
            "rtp",
            &target,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(Error::from)
}

fn build_source_args(input: &str, piped: bool, port: u16, config: &MixedAvConfig) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".into(),
        "-loglevel".into(),
        "error".into(),
        "-filter_threads".into(),
        "1".into(),
    ];
    if !piped {
        args.push("-nostdin".into());
    }
    if !piped || config.seek_secs == 0.0 {
        args.push("-re".into());
    }
    if !piped && config.seek_secs > 0.0 {
        args.extend(["-ss".into(), config.seek_secs.to_string()]);
    }
    args.extend(["-i".into(), input.into()]);
    if piped && config.seek_secs > 0.0 {
        args.extend(["-ss".into(), config.seek_secs.to_string()]);
    }
    args.extend(build_video_output_args(port, config));
    if piped && config.seek_secs > 0.0 {
        args.extend(["-ss".into(), config.seek_secs.to_string()]);
    }
    args.extend(
        [
            "-map",
            "0:a:0?",
            "-vn",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-af",
            "aresample=async=1:first_pts=0",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
        ]
        .map(str::to_owned),
    );
    if let Some((accelerator, format)) = &config.hardware_decoder {
        if let Some(index) = args.iter().position(|arg| arg == "-i") {
            args.splice(
                index..index,
                [
                    "-hwaccel".into(),
                    accelerator.clone(),
                    "-hwaccel_output_format".into(),
                    format.clone(),
                ],
            );
        }
        if let Some(index) = args.iter().position(|arg| arg == "-vf") {
            args[index + 1] = format!("hwdownload,format=nv12,{}", args[index + 1]);
        }
    }
    args
}

fn build_video_output_args(port: u16, config: &MixedAvConfig) -> Vec<String> {
    let filter = format!(
        "scale={}:{}:force_original_aspect_ratio=decrease:force_divisible_by=2,fps={}",
        config.width, config.height, config.fps
    );
    let threads = config.threads.clamp(1, 2).to_string();
    let bitrate = format!("{}k", config.video_bitrate_kbps);
    let maxrate = format!("{}k", config.video_bitrate_kbps * 5 / 4);
    let fps = config.fps.to_string();
    let target = format!("rtp://127.0.0.1:{port}?pkt_size=1200");
    let encoder = config.hardware_encoder.as_deref().unwrap_or("libvpx");
    let mut args: Vec<_> = [
        "-map",
        "0:v:0",
        "-an",
        "-vf",
        &filter,
        "-c:v",
        encoder,
        "-threads",
        &threads,
        "-b:v",
        &bitrate,
        "-maxrate",
        &maxrate,
        "-bufsize",
        &bitrate,
        "-g",
        &fps,
        "-payload_type",
        "96",
        "-f",
        "rtp",
        &target,
    ]
    .map(str::to_owned)
    .into();
    if config.hardware_encoder.is_none()
        && let Some(idx) = args.iter().position(|a| a == "-threads")
    {
        args.splice(
            idx..idx,
            [
                "-deadline",
                "realtime",
                "-cpu-used",
                "8",
                "-lag-in-frames",
                "0",
                "-auto-alt-ref",
                "0",
                "-error-resilient",
                "1",
            ]
            .map(str::to_owned),
        );
    }
    args
}

#[derive(Default)]
struct VideoClock {
    first: Mutex<Option<Instant>>,
    ready: Notify,
}

impl VideoClock {
    fn start(&self) -> Instant {
        let start = *self
            .first
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(Instant::now);
        self.ready.notify_one();
        start
    }

    async fn wait(&self) {
        loop {
            let ready = self.ready.notified();
            if self
                .first
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_some()
            {
                return;
            }
            ready.await;
        }
    }
}

fn transmit_pcm(
    mut pcm: ChildStdout,
    mut encoder: ChildStdin,
    gain: GainFn,
    video: Arc<VideoClock>,
    errors: Arc<Mutex<String>>,
) -> JoinHandle<()> {
    // Bounded 512 x 20ms (~10s) queue keeps FFmpeg stdout drained while waiting for the first VP8 keyframe.
    let (tx, mut rx) = mpsc::channel::<[u8; 3840]>(512);
    let reader_errors = Arc::clone(&errors);
    let reader = tokio::spawn(async move {
        loop {
            let mut frame = [0_u8; 3840];
            let mut filled = 0;
            while filled < frame.len() {
                match pcm.read(&mut frame[filled..]).await {
                    Ok(0) => break,
                    Ok(count) => filled += count,
                    Err(error) => {
                        append_error(&reader_errors, &error.to_string());
                        return;
                    }
                }
            }
            if filled == 0 {
                break;
            }
            if tx.send(frame).await.is_err() {
                break;
            }
        }
    });

    tokio::spawn(async move {
        let mut next_tick: Option<Instant> = None;
        let mut scaled = Vec::with_capacity(3840);
        while let Some(frame) = rx.recv().await {
            video.wait().await;
            let now = Instant::now();
            let target = match next_tick {
                Some(t) if now.saturating_duration_since(t) <= Duration::from_millis(100) => t,
                _ => now,
            };
            if target > now {
                tokio::time::sleep_until(target.into()).await;
            }
            next_tick = Some(target + Duration::from_millis(20));

            scale_s16le(&frame, gain(), &mut scaled);
            if let Err(error) = encoder.write_all(&scaled).await {
                append_error(&errors, &error.to_string());
                break;
            }
        }
        reader.abort();
        let _ = encoder.shutdown().await;
    })
}

fn scale_s16le(input: &[u8], gain: f32, output: &mut Vec<u8>) {
    let clamped = if gain.is_finite() {
        gain.clamp(0.0, 2.0)
    } else {
        1.0
    };
    output.clear();
    output.reserve(input.len());
    for chunk in input.as_chunks::<2>().0 {
        let sample = i16::from_le_bytes(*chunk);
        let val = (f32::from(sample) * clamped)
            .round()
            .clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16;
        output.extend_from_slice(&val.to_le_bytes());
    }
}

fn forward_video_rtp(
    socket: UdpSocket,
    tx: mpsc::Sender<MixedAvPacket>,
    stopped: Arc<AtomicBool>,
    clock: Arc<VideoClock>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buffer = [0_u8; 2048];
        let mut first = None;
        while !stopped.load(Ordering::SeqCst) {
            let Ok(count) = socket.recv(&mut buffer).await else {
                break;
            };
            if count < 12 {
                continue;
            }
            let timestamp = u32::from_be_bytes([buffer[4], buffer[5], buffer[6], buffer[7]]);
            let base = *first.get_or_insert(timestamp);
            let elapsed =
                Duration::from_secs_f64(f64::from(timestamp.wrapping_sub(base)) / 90_000.0);
            tokio::time::sleep_until((clock.start() + elapsed).into()).await;
            if tx
                .send(MixedAvPacket::Video {
                    bytes: buffer[..count].to_vec(),
                    elapsed,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    })
}

fn forward_audio_rtp(
    socket: UdpSocket,
    tx: mpsc::Sender<MixedAvPacket>,
    stopped: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buffer = [0_u8; 2048];
        while !stopped.load(Ordering::SeqCst) {
            let Ok(count) = socket.recv(&mut buffer).await else {
                break;
            };
            if count < 12 {
                continue;
            }
            if tx
                .send(MixedAvPacket::Audio {
                    bytes: buffer[..count].to_vec(),
                })
                .await
                .is_err()
            {
                break;
            }
        }
    })
}

fn append_error(errors: &Mutex<String>, message: &str) {
    let mut errors = errors
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let remaining = 16_384_usize.saturating_sub(errors.len());
    errors.extend(message.chars().take(remaining / 4));
}

fn drain_errors(mut pipe: ChildStderr, errors: Arc<Mutex<String>>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buffer = [0_u8; 4096];
        while let Ok(count) = pipe.read(&mut buffer).await {
            if count == 0 {
                break;
            }
            append_error(&errors, &String::from_utf8_lossy(&buffer[..count]));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mixed_av_session_emits_vp8_and_opus_rtp_and_shuts_down_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let webm = dir.path().join("sample.webm");
        let status = Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=64x48:rate=10:duration=0.6",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:sample_rate=48000:duration=0.6",
                "-c:v",
                "libvpx",
                "-c:a",
                "libopus",
                "-y",
            ])
            .arg(&webm)
            .status()
            .await
            .expect("ffmpeg required");
        assert!(status.success());

        let api = Ffmpeg::new(crate::ffmpeg::Config::default()).unwrap();
        let mut session = api
            .spawn_mixed_av_rtp(
                MixedAvInput::LocalFile(webm),
                MixedAvConfig {
                    width: 64,
                    height: 48,
                    fps: 10,
                    video_bitrate_kbps: 200,
                    audio_bitrate_kbps: 64,
                    threads: 1,
                    ..MixedAvConfig::default()
                },
                Arc::new(|| 0.75),
            )
            .await
            .unwrap();

        let mut video_pkts = 0usize;
        let mut audio_pkts = 0usize;
        let deadline = tokio::time::sleep(Duration::from_secs(6));
        tokio::pin!(deadline);
        while video_pkts == 0 || audio_pkts == 0 {
            tokio::select! {
                () = &mut deadline => break,
                pkt = session.recv_packet() => match pkt {
                    Some(MixedAvPacket::Video { bytes, .. }) => {
                        assert!(bytes.len() >= 12);
                        video_pkts += 1;
                    }
                    Some(MixedAvPacket::Audio { bytes }) => {
                        assert!(bytes.len() >= 12);
                        audio_pkts += 1;
                    }
                    None => break,
                }
            }
        }
        session.shutdown().await;
        assert!(video_pkts > 0, "expected VP8 RTP packets");
        assert!(audio_pkts > 0, "expected Opus RTP packets");
    }
}
