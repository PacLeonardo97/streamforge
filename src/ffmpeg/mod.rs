//! External FFmpeg/FFprobe operations with bounded pipes and explicit child reaping.
//! Inputs are local files, owned bridges or borrowed sequential readers. Network
//! sources must be opened through a policy-enforcing provider/bridge before
//! passing their bytes to a media pipeline.
use crate::core::{CancellationToken, Error, FrameRate, HdrMetadata, MediaTrack, Metadata, Result};
use serde::Deserialize;
use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::{Semaphore, SemaphorePermit},
};

/// Configuration for incremental signed 16-bit little-endian PCM.
#[derive(Debug, Clone, Copy)]
pub struct PcmStreamConfig {
    /// Number of interleaved audio channels, from one to eight.
    pub channels: u8,
    /// Output sample rate in Hz.
    pub sample_rate: u32,
    /// Maximum PCM bytes held in the streaming buffer.
    pub chunk_bytes: usize,
}

impl Default for PcmStreamConfig {
    fn default() -> Self {
        Self {
            channels: 2,
            sample_rate: 48_000,
            chunk_bytes: 3840,
        }
    }
}

impl PcmStreamConfig {
    fn validate(self) -> Result<usize> {
        let frame_bytes = usize::from(self.channels) * 2;

        if self.channels == 0
            || self.channels > 8
            || self.sample_rate == 0
            || self.sample_rate > 384_000
            || self.chunk_bytes == 0
            || self.chunk_bytes > 1024 * 1024
            || !self.chunk_bytes.is_multiple_of(frame_bytes)
        {
            return Err(Error::Invalid("invalid PCM stream configuration".into()));
        }

        Ok(frame_bytes)
    }
}

/// Statistics from a successfully completed PCM stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PcmStreamStats {
    /// Number of PCM bytes delivered to the sink.
    pub bytes: u64,
    /// Number of complete interleaved sample frames delivered.
    pub frames: u64,
}

/// Limits and executable paths. Clones copy configuration; Ffmpeg clones share admission.
#[derive(Clone)]
pub struct Config {
    /// FFmpeg executable; passed directly to the OS, without a shell.
    pub ffmpeg: PathBuf,
    /// FFprobe executable.
    pub ffprobe: PathBuf,
    /// Maximum subprocess runtime for finite operations.
    /// Continuous PCM streaming uses this value as an I/O inactivity limit.
    /// RTP encoding uses it as a media progress inactivity limit.
    /// Admission and filesystem preparation/publication/cleanup are outside
    /// these deadlines.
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
    resources: Arc<Resources>,
}
/// Component-local observations, shared by clones. Fields are independently
/// sampled and do not constitute an atomic transaction or OS process/RSS census.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceSnapshot {
    /// Configured admission ceiling.
    pub configured_process_limit: usize,
    /// Permits held by operations, including preparation and cleanup.
    pub admitted_operation_permits: usize,
    /// Child handles currently owned by polled library operations.
    pub owned_child_handles: u64,
    /// Successfully spawned direct children.
    pub started: u64,
    /// Direct children observed reaped after awaiting their operation.
    pub reaped: u64,
    /// Handles dropped without confirming reaping, including abandoned futures.
    /// Kill-on-drop requests termination but does not prove OS exit.
    pub reaping_unconfirmed: u64,
    /// Spawned operations completed through cancellation handling.
    pub cancelled: u64,
    /// Spawned operations completed through timeout handling.
    pub timed_out: u64,
    /// Other completed spawned-operation failures, including nonzero exit status.
    pub failed: u64,
}
#[derive(Default)]
struct Resources {
    owned: AtomicU64,
    started: AtomicU64,
    reaped: AtomicU64,
    unconfirmed: AtomicU64,
    cancelled: AtomicU64,
    timed_out: AtomicU64,
    failed: AtomicU64,
}
fn increment(counter: &AtomicU64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(1))
    });
}
pub(super) struct OwnedChild {
    child: tokio::process::Child,
    resources: Arc<Resources>,
    confirmed: bool,
}
impl std::ops::Deref for OwnedChild {
    type Target = tokio::process::Child;
    fn deref(&self) -> &Self::Target {
        &self.child
    }
}
impl std::ops::DerefMut for OwnedChild {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.child
    }
}
impl OwnedChild {
    pub(super) fn finish<T>(&mut self, result: &Result<T>, unsuccessful_exit: bool) {
        if self.child.id().is_none() {
            self.confirmed = true;
            increment(&self.resources.reaped);
        }
        match result {
            Err(Error::Cancelled) => increment(&self.resources.cancelled),
            Err(Error::Timeout) => increment(&self.resources.timed_out),
            Err(_) => increment(&self.resources.failed),
            Ok(_) if unsuccessful_exit => increment(&self.resources.failed),
            Ok(_) => {}
        }
    }
}
impl Drop for OwnedChild {
    fn drop(&mut self) {
        self.resources.owned.fetch_sub(1, Ordering::Relaxed);
        if !self.confirmed {
            increment(&self.resources.unconfirmed);
        }
    }
}
struct ProcessOutput {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    status: std::process::ExitStatus,
}

struct ConversionAttempt {
    result: Result<()>,
    unavailable: bool,
}

/// A successful bounded process result. Diagnostics are deliberately not returned.
pub struct Output {
    /// Captured stdout, bounded by configuration.
    pub stdout: Vec<u8>,
}
/// Encoding for an in-memory single-frame thumbnail.
#[derive(Clone, Copy)]
pub enum ThumbnailFormat {
    /// Lossless PNG.
    Png,
    /// JPEG with FFmpeg quality level 4.
    Jpeg,
}
async fn capture(mut reader: impl AsyncRead + Unpin, limit: usize) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = Box::new([0u8; 8192]);
    loop {
        let count = reader.read(buffer.as_mut()).await?;
        if count == 0 {
            return Ok(output);
        }
        if count > limit.saturating_sub(output.len()) {
            return Err(Error::Exhausted("subprocess output"));
        }
        output.extend_from_slice(&buffer[..count]);
    }
}

// All admitted subprocess operations retain their permit until
// cooperative cancellation and direct-child reaping complete.
async fn reap_failed_child<T>(child: &mut tokio::process::Child, result: &Result<T>) -> Result<()> {
    if result.is_err() {
        if child.try_wait()?.is_none() {
            // A child can exit between try_wait and start_kill.
            // Waiting below remains necessary in either case.
            let _ = child.start_kill();
        }

        child.wait().await?;
    }

    Ok(())
}

// Streaming operations use an inactivity deadline for their
// stdout consumer, followed by a bounded completion phase.
async fn supervise_stream<T>(
    child: &mut tokio::process::Child,
    stderr: tokio::process::ChildStderr,
    output: impl std::future::Future<Output = Result<T>>,
    timeout: Duration,
    stderr_bytes: usize,
    cancel: &CancellationToken,
    encoder_finished: Option<&CancellationToken>,
) -> Result<T> {
    let output_finished = CancellationToken::new();

    let operation = async {
        let (value, _stderr, status) = tokio::try_join!(
            async {
                let result = output.await;

                output_finished.cancel();

                result
            },
            async {
                let capture = capture(stderr, stderr_bytes);

                tokio::pin!(capture);

                tokio::select! {
                    biased;
                    result = &mut capture => result,
                    () = output_finished.cancelled() => {
                        tokio::time::timeout(
                            timeout,
                            &mut capture,
                        )
                        .await
                        .map_err(|_| Error::Timeout)?
                    }
                }
            },
            async {
                let wait = child.wait();

                tokio::pin!(wait);

                let status = tokio::select! {
                    biased;
                    result = &mut wait => result.map_err(Error::Io),
                    () = output_finished.cancelled() => {
                        tokio::time::timeout(
                            timeout,
                            &mut wait,
                        )
                        .await
                        .map_err(|_| Error::Timeout)?
                        .map_err(Error::Io)
                    }
                }?;
                if !status.success() {
                    return Err(Error::Provider(format!(
                        "media subprocess exited with {status}"
                    )));
                }
                if let Some(finished) = encoder_finished {
                    finished.cancel();
                }
                Ok::<_, Error>(status)
            },
        )?;

        if !status.success() {
            return Err(Error::Provider(format!(
                "media subprocess exited with {status}"
            )));
        }

        Ok(value)
    };

    let result = tokio::select! {
        biased;
        () = cancel.cancelled() => Err(Error::Cancelled),
        result = operation => result,
    };

    reap_failed_child(child, &result).await?;

    result
}

// One bounded feed future, owned by the supervising operation rather than a
// detached task. Cancellation/error drops stdin before child cleanup completes.
async fn feed_stdin(
    reader: Option<&mut (dyn AsyncRead + Unpin + Send)>,
    stdin: Option<tokio::process::ChildStdin>,
    timeout: Duration,
    cancel: &CancellationToken,
    encoder_finished: &CancellationToken,
) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let Some(reader) = reader else {
        return Ok(());
    };
    let mut stdin = stdin.ok_or(Error::Task)?;
    let mut buffer = vec![0_u8; 8192].into_boxed_slice();
    loop {
        // Provider errors are polled before normal encoder completion: a source
        // BrokenPipe is an input failure, distinct from our child's closed stdin.
        let count = tokio::select! { biased;
            () = cancel.cancelled() => return Err(Error::Cancelled),
            result = crate::core::bounded(cancel, timeout, async { reader.read(&mut buffer).await.map_err(Error::Io) }) => result?,
            () = encoder_finished.cancelled() => return Ok(()),
        };
        if count == 0 {
            break;
        }
        let written = tokio::select! { biased;
            () = cancel.cancelled() => return Err(Error::Cancelled),
            result = crate::core::bounded(cancel, timeout, async { stdin.write_all(&buffer[..count]).await.map_err(Error::Io) }) => result,
            () = encoder_finished.cancelled() => return Ok(()),
        };
        match written {
            Ok(()) => {}
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::BrokenPipe => {
                // Only the supervisor's observed successful exit can establish
                // normal input closure. Nonzero exit fails its sibling future.
                match crate::core::bounded(cancel, timeout, async {
                    encoder_finished.cancelled().await;
                    Ok(())
                })
                .await
                {
                    Ok(()) => return Ok(()),
                    Err(Error::Cancelled) => return Err(Error::Cancelled),
                    Err(_) => return Err(Error::Io(error)),
                }
            }
            Err(error) => return Err(error),
        }
    }
    crate::core::bounded(cancel, timeout, async {
        stdin.shutdown().await.map_err(Error::Io)
    })
    .await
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
            resources: Arc::new(Resources::default()),
            config,
        })
    }
    async fn run(
        &self,
        program: &OsStr,
        args: &[OsString],
        cancel: &CancellationToken,
    ) -> Result<Output> {
        let _permit = self.process_permit(cancel).await?;
        self.run_admitted(program, args, cancel).await
    }
    /// Observe logical admission and child-handle lifecycle. An unconfirmed
    /// dropped child may already have exited; these counters do not assert that
    /// a process remains alive. No global registry or unbounded labels are kept.
    pub fn resources(&self) -> ResourceSnapshot {
        let r = &self.resources;
        ResourceSnapshot {
            configured_process_limit: self.config.processes,
            admitted_operation_permits: self
                .config
                .processes
                .saturating_sub(self.permits.available_permits()),
            owned_child_handles: r.owned.load(Ordering::Relaxed),
            started: r.started.load(Ordering::Relaxed),
            reaped: r.reaped.load(Ordering::Relaxed),
            reaping_unconfirmed: r.unconfirmed.load(Ordering::Relaxed),
            cancelled: r.cancelled.load(Ordering::Relaxed),
            timed_out: r.timed_out.load(Ordering::Relaxed),
            failed: r.failed.load(Ordering::Relaxed),
        }
    }
    pub(super) fn track_child(&self, child: tokio::process::Child) -> OwnedChild {
        increment(&self.resources.started);
        increment(&self.resources.owned);
        OwnedChild {
            child,
            resources: Arc::clone(&self.resources),
            confirmed: false,
        }
    }
    async fn process_permit<'a>(
        &'a self,
        cancel: &CancellationToken,
    ) -> Result<SemaphorePermit<'a>> {
        self.process_permits(1, cancel).await
    }
    pub(super) async fn process_permits<'a>(
        &'a self,
        count: u32,
        cancel: &CancellationToken,
    ) -> Result<SemaphorePermit<'a>> {
        if self.config.processes < count as usize {
            return Err(Error::Exhausted("process pool"));
        }
        tokio::select! { biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            permit = self.permits.acquire_many(count) => permit.map_err(|_| Error::Exhausted("process pool"))
        }
    }
    // Caller retains a process permit through child reaping and owned-file cleanup.
    async fn run_admitted(
        &self,
        program: &OsStr,
        args: &[OsString],
        cancel: &CancellationToken,
    ) -> Result<Output> {
        let output = self.run_admitted_detailed(program, args, cancel).await?;
        if !output.status.success() {
            return Err(Error::Provider(format!(
                "media subprocess exited with {}",
                output.status
            )));
        }
        Ok(Output {
            stdout: output.stdout,
        })
    }
    pub(super) async fn run_piped_bytes(
        &self,
        args: &[OsString],
        input: &[u8],
        max_stdout: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        use tokio::io::AsyncWriteExt;
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let _permit = self.process_permit(cancel).await?;
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut child = Command::new(self.config.ffmpeg.as_os_str())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map(|child| self.track_child(child))?;
        let mut stdin = child.stdin.take().ok_or(Error::Task)?;
        let stdout = child.stdout.take().ok_or(Error::Task)?;
        let stderr = child.stderr.take().ok_or(Error::Task)?;
        let operation = async {
            let write_fut = async {
                stdin.write_all(input).await.map_err(Error::Io)?;
                stdin.shutdown().await.map_err(Error::Io)?;
                drop(stdin);
                Ok::<(), Error>(())
            };
            let ((), stdout_bytes, _stderr_bytes, status) = tokio::try_join!(
                write_fut,
                capture(stdout, max_stdout),
                capture(stderr, self.config.stderr_bytes),
                async { child.wait().await.map_err(Error::Io) }
            )?;
            if !status.success() {
                return Err(Error::Provider(format!(
                    "media subprocess exited with {status}"
                )));
            }
            Ok(stdout_bytes)
        };
        let result = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            res = tokio::time::timeout(self.config.timeout, operation) => {
                res.map_err(|_| Error::Timeout)?
            }
        };
        reap_failed_child(&mut child, &result).await?;
        let unsuccessful = result.is_err();
        child.finish(&result, unsuccessful);
        result
    }
    async fn run_admitted_detailed(
        &self,
        program: &OsStr,
        args: &[OsString],
        cancel: &CancellationToken,
    ) -> Result<ProcessOutput> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map(|child| self.track_child(child))?;
        let stdout = child.stdout.take().ok_or(Error::Task)?;
        let stderr = child.stderr.take().ok_or(Error::Task)?;
        let operation = async {
            let (stdout, stderr, status) = tokio::try_join!(
                capture(stdout, self.config.stdout_bytes),
                capture(stderr, self.config.stderr_bytes),
                async { child.wait().await.map_err(Error::Io) }
            )?;
            Ok(ProcessOutput {
                stdout,
                stderr,
                status,
            })
        };
        let result = tokio::select! {biased;()=cancel.cancelled()=>Err(Error::Cancelled),r=tokio::time::timeout(self.config.timeout,operation)=>r.map_err(|_|Error::Timeout).and_then(|r|r)};
        let cleanup = reap_failed_child(&mut child, &result).await;
        let result = cleanup.and(result);
        let unsuccessful = result.as_ref().is_ok_and(|output| !output.status.success());
        child.finish(&result, unsuccessful);
        result
    }
    /// Probe all streams and container metadata. Rejects missing binaries, invalid
    /// media, output overflow, timeout and cancellation. Never invents duration.
    pub async fn probe(&self, input: &Path, cancel: &CancellationToken) -> Result<Metadata> {
        let input = local_input(input).await?;
        self.probe_input(input.into_os_string(), "file,pipe", cancel)
            .await
    }
    /// Probe only a live bridge created by this library, without materializing its
    /// payload. No arbitrary network URL is accepted. The caller must retain the
    /// bridge through completion; shutdown or unavailable bytes propagate errors.
    #[cfg(feature = "torrent")]
    pub async fn probe_bridge(
        &self,
        bridge: &crate::torrent::http::Bridge,
        cancel: &CancellationToken,
    ) -> Result<Metadata> {
        self.probe_input(bridge.url().into(), "http,tcp", cancel)
            .await
    }
    async fn probe_input(
        &self,
        input: OsString,
        protocols: &str,
        cancel: &CancellationToken,
    ) -> Result<Metadata> {
        let mut args = words(&[
            "-v",
            "error",
            "-protocol_whitelist",
            protocols,
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
            "-show_streams",
            "-show_format",
            "-of",
            "json",
        ]);
        args.push(input);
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
                .map(|s| {
                    let frame_rate = s
                        .avg_frame_rate
                        .as_deref()
                        .and_then(FrameRate::parse_rational)
                        .or_else(|| {
                            s.r_frame_rate
                                .as_deref()
                                .and_then(FrameRate::parse_rational)
                        });
                    let bitrate = s
                        .bit_rate
                        .as_deref()
                        .and_then(|b| b.trim().parse::<u64>().ok())
                        .filter(|&b| b > 0);
                    let pixel_format = s
                        .pix_fmt
                        .map(|p| p.trim().to_string())
                        .filter(|p| !p.is_empty() && !p.eq_ignore_ascii_case("unknown"));
                    let language = s.tags.as_ref().and_then(|tags| {
                        tags.iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("language"))
                            .map(|(_, v)| v.trim().to_string())
                            .filter(|v| {
                                !v.is_empty()
                                    && !v.eq_ignore_ascii_case("und")
                                    && !v.eq_ignore_ascii_case("unknown")
                            })
                    });
                    let profile = s
                        .profile
                        .map(|p| p.trim().to_string())
                        .filter(|p| !p.is_empty() && !p.eq_ignore_ascii_case("unknown"));
                    let hdr = HdrMetadata::from_color_fields(
                        s.color_transfer,
                        s.color_primaries,
                        s.color_space,
                    );
                    let channel_layout = s
                        .channel_layout
                        .map(|c| c.trim().to_string())
                        .filter(|c| !c.is_empty() && !c.eq_ignore_ascii_case("unknown"));
                    MediaTrack {
                        index: s.index,
                        codec: s.codec_name,
                        kind: s.codec_type.unwrap_or_else(|| "unknown".into()),
                        width: s.width.filter(|&w| w > 0),
                        height: s.height.filter(|&h| h > 0),
                        sample_rate: s
                            .sample_rate
                            .and_then(|r| r.trim().parse::<u32>().ok())
                            .filter(|&r| r > 0),
                        channels: s.channels.filter(|&c| c > 0),
                        frame_rate,
                        bitrate,
                        pixel_format,
                        language,
                        profile,
                        hdr,
                        channel_layout,
                    }
                })
                .collect(),
        })
    }
    /// Transcode/remux a local file and atomically publish a new output.
    /// Existing entries (including dangling symlinks) return `Error::Io` with
    /// `AlreadyExists`. Other filesystem errors propagate without being treated
    /// as absence. FFmpeg retains `-n` and writes only to an owned staging directory.
    /// A same-filesystem, no-replace hard link publishes the complete file, so a
    /// concurrent creator is never overwritten. Filesystems without hard-link
    /// support return an I/O error; no replacing fallback is attempted.
    /// Failure or cooperative cancellation removes only owned staging data.
    /// Cancellation racing with the final commit may leave a complete new output;
    /// published destinations are never removed. Dropped futures request best-effort
    /// background staging cleanup; await cancellation for completion guarantees.
    /// The destination parent must remain a trusted, stable directory. Seek uses
    /// an input byte-seekable file. Cleanup errors take precedence over an operation
    /// error and can be returned after a successful commit.
    pub async fn convert(
        &self,
        input: &Path,
        output: &Path,
        options: &Encode,
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.convert_selected(input, output, options, None, cancel)
            .await?
            .result
    }
    async fn convert_selected(
        &self,
        input: &Path,
        output: &Path,
        options: &Encode,
        plan: Option<&hardware::Plan>,
        cancel: &CancellationToken,
    ) -> Result<ConversionAttempt> {
        options.validate()?;
        let input = local_input(input).await?;
        let output = absolute_output(output).await?;
        ensure_destination_missing(&output).await?;
        let _permit = self.process_permit(cancel).await?;
        // A preceding operation can finish while admission is pending.
        ensure_destination_missing(&output).await?;
        let parent = output
            .parent()
            .ok_or_else(|| Error::Invalid("output needs a parent directory".into()))?;
        let name = output
            .file_name()
            .ok_or_else(|| Error::Invalid("output needs a file name".into()))?;
        let parent = tokio::fs::canonicalize(parent).await?;
        let destination = parent.join(name);
        let staging = StagedOutput::new(parent).await?;
        let staged_file = staging.path().join("output");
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
        if let Some(plan) = plan {
            args.extend(plan.input_args());
        }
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
            plan.map_or(options.video.name(), |plan| plan.encoder),
            "-c:a",
            options.audio.name(),
        ]));
        if let Some(plan) = plan {
            args.extend(plan.output_args());
        }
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
        args.push(staged_file.clone().into_os_string());
        let mut unavailable = false;
        let result = async {
            let process = self
                .run_admitted_detailed(self.config.ffmpeg.as_os_str(), &args, cancel)
                .await?;
            if !process.status.success() {
                unavailable =
                    plan.is_some_and(|p| hardware::backend_unavailable(&process.stderr, p.backend));
                return Err(Error::Provider(format!(
                    "media subprocess exited with {}",
                    process.status
                )));
            }
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !tokio::fs::symlink_metadata(&staged_file)
                .await?
                .file_type()
                .is_file()
            {
                return Err(Error::Invalid(
                    "encoder output is not a regular file".into(),
                ));
            }
            // Atomic no-replace publication, including against other processes.
            // Never rename over, open for truncation, or remove the destination.
            tokio::fs::hard_link(&staged_file, &destination).await?;
            Ok(())
        }
        .await;
        staging.close().await?;
        Ok(ConversionAttempt {
            result,
            unavailable,
        })
    }
    /// Generate a single PNG thumbnail at a configured position, bounded in memory.
    pub async fn thumbnail(
        &self,
        input: &Path,
        position: Duration,
        width: u16,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        self.thumbnail_as(input, position, width, ThumbnailFormat::Png, cancel)
            .await
    }
    /// Generate a PNG or JPEG thumbnail without writing consumer-owned files.
    /// Width must be positive. Admission, subprocess diagnostics, captured bytes,
    /// cancellation and deadlines follow this process owner's configured limits.
    pub async fn thumbnail_as(
        &self,
        input: &Path,
        position: Duration,
        width: u16,
        format: ThumbnailFormat,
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
            match format {
                ThumbnailFormat::Png => "png",
                ThumbnailFormat::Jpeg => "mjpeg",
            },
            "-q:v",
            "4",
            "-f",
            "image2pipe",
            "pipe:1",
        ]));
        let output = self
            .run(self.config.ffmpeg.as_os_str(), &args, cancel)
            .await?;
        let valid = match format {
            ThumbnailFormat::Png => output.stdout.starts_with(b"\x89PNG\r\n\x1a\n"),
            ThumbnailFormat::Jpeg => {
                output.stdout.starts_with(&[0xff, 0xd8]) && output.stdout.ends_with(&[0xff, 0xd9])
            }
        };
        if !valid {
            return Err(Error::Invalid("thumbnail has no encoded frame".into()));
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
        let input = local_input(input).await?;

        self.pcm_input(
            (input.into_os_string(), "file,pipe"),
            duration,
            channels,
            sample_rate,
            cancel,
        )
        .await
    }

    /// Decode a bounded PCM excerpt from a live library-owned HTTP bridge.
    ///
    /// No intermediate media file is created. Arbitrary network URLs
    /// are not accepted. Output, process and cancellation limits are
    /// identical to the local PCM API.
    ///
    /// The caller must retain the bridge until decoding completes.
    #[cfg(feature = "torrent")]
    pub async fn pcm_bridge(
        &self,
        bridge: &crate::torrent::http::Bridge,
        duration: Duration,
        channels: u8,
        sample_rate: u32,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        self.pcm_input(
            (bridge.url().into(), "http,tcp"),
            duration,
            channels,
            sample_rate,
            cancel,
        )
        .await
    }

    async fn pcm_input(
        &self,
        (input, protocols): (OsString, &str),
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
        let mut args = words(&[
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            protocols,
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
            "-i",
        ]);
        args.push(input);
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
    /// Decode a local file incrementally into a caller-owned sink.
    ///
    /// The sink receives frame-aligned signed 16-bit little-endian PCM.
    /// Slow sinks apply backpressure without accumulating the full output.
    /// The configured subprocess deadline remains enforced.
    ///
    /// Cancellation or failure may leave a partial stream in the sink.
    /// The sink is flushed on success but is never closed by this method.
    pub async fn pcm_stream(
        &self,
        input: &Path,
        options: PcmStreamConfig,
        sink: &mut (impl tokio::io::AsyncWrite + Unpin),
        cancel: &CancellationToken,
    ) -> Result<PcmStreamStats> {
        options.validate()?;
        let input = local_input(input).await?;

        self.pcm_stream_input(
            (input.into_os_string(), "file,pipe"),
            options,
            sink,
            None,
            cancel,
        )
        .await
    }

    /// Decode a local file incrementally into a caller-owned sink while emitting
    /// bounded [`crate::core::Event::Started`], [`crate::core::Event::Progress`],
    /// [`crate::core::Event::Failed`], and [`crate::core::Event::Stopped`] events.
    ///
    /// Subprocesses and process concurrency permits are released before awaiting
    /// terminal event delivery. Terminal delivery is bounded by cancellation and
    /// `self.config.timeout.min(Events::DEFAULT_TERMINAL_TIMEOUT)`, recording any
    /// undelivered terminal event in [`crate::core::Events::failed_terminal`]
    /// without masking the underlying media result.
    pub async fn pcm_stream_with_events(
        &self,
        input: &Path,
        options: PcmStreamConfig,
        sink: &mut (impl tokio::io::AsyncWrite + Unpin),
        events: &crate::core::Events,
        cancel: &CancellationToken,
    ) -> Result<PcmStreamStats> {
        options.validate()?;
        let input = local_input(input).await?;

        self.pcm_stream_input(
            (input.into_os_string(), "file,pipe"),
            options,
            sink,
            Some(events),
            cancel,
        )
        .await
    }

    /// Decode a library-owned HTTP bridge incrementally into a sink.
    ///
    /// No intermediate media file is created. The caller retains the
    /// bridge until the operation completes. Arbitrary URLs are rejected
    /// by construction.
    #[cfg(feature = "torrent")]
    pub async fn pcm_stream_bridge(
        &self,
        bridge: &crate::torrent::http::Bridge,
        options: PcmStreamConfig,
        sink: &mut (impl tokio::io::AsyncWrite + Unpin),
        cancel: &CancellationToken,
    ) -> Result<PcmStreamStats> {
        self.pcm_stream_input(
            (bridge.url().into(), "http,tcp"),
            options,
            sink,
            None,
            cancel,
        )
        .await
    }

    async fn pcm_stream_input(
        &self,
        (input, protocols): (OsString, &str),
        options: PcmStreamConfig,
        sink: &mut (impl tokio::io::AsyncWrite + Unpin),
        events: Option<&crate::core::Events>,
        cancel: &CancellationToken,
    ) -> Result<PcmStreamStats> {
        let frame_bytes = options.validate()?;

        let permit = self.process_permit(cancel).await?;

        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if let Some(events) = events {
            let _ = events.try_send(crate::core::Event::Started);
        }

        let mut args = words(&[
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            protocols,
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
            "-i",
        ]);

        args.push(input);

        args.extend(words(&[
            "-map",
            "0:a:0",
            "-vn",
            "-sn",
            "-dn",
            "-ac",
            &options.channels.to_string(),
            "-ar",
            &options.sample_rate.to_string(),
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
        ]));

        let mut child = Command::new(&self.config.ffmpeg)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map(|child| self.track_child(child))?;

        let stdout = child.stdout.take().ok_or(Error::Task)?;
        let stderr = child.stderr.take().ok_or(Error::Task)?;

        let result = supervise_stream(
            &mut child,
            stderr,
            forward_pcm(
                stdout,
                sink,
                options.chunk_bytes,
                frame_bytes,
                options.sample_rate,
                self.config.timeout,
                events,
            ),
            self.config.timeout,
            self.config.stderr_bytes,
            cancel,
            None,
        )
        .await;
        child.finish(&result, false);
        drop(child);
        drop(permit);
        if let Some(events) = events {
            let event_timeout = self
                .config
                .timeout
                .min(crate::core::Events::DEFAULT_TERMINAL_TIMEOUT);
            let terminal_event = match &result {
                Ok(_) => crate::core::Event::Stopped,
                Err(err) => crate::core::Event::Failed(crate::core::FailureEvent {
                    category: crate::core::FailureCategory::from_error(err),
                    message: err.to_string(),
                    terminal: true,
                }),
            };
            let _ = events
                .send_terminal(terminal_event, event_timeout, cancel)
                .await;
        }
        result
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
async fn forward_pcm(
    mut reader: impl AsyncRead + Unpin,
    sink: &mut (impl tokio::io::AsyncWrite + Unpin),
    chunk_bytes: usize,
    frame_bytes: usize,
    sample_rate: u32,
    timeout: Duration,
    events: Option<&crate::core::Events>,
) -> Result<PcmStreamStats> {
    use tokio::io::AsyncWriteExt;

    let mut buffer = vec![0u8; chunk_bytes];
    let mut pending = 0usize;
    let mut delivered = 0u64;

    loop {
        let count = tokio::time::timeout(timeout, reader.read(&mut buffer[pending..]))
            .await
            .map_err(|_| Error::Timeout)??;

        if count == 0 {
            if pending != 0 {
                return Err(Error::Invalid("PCM output is not frame-aligned".into()));
            }

            tokio::time::timeout(timeout, sink.flush())
                .await
                .map_err(|_| Error::Timeout)??;

            return Ok(PcmStreamStats {
                bytes: delivered,
                frames: delivered / frame_bytes as u64,
            });
        }

        pending += count;

        let aligned = pending - pending % frame_bytes;

        if aligned == 0 {
            continue;
        }

        let mut written = 0;

        while written < aligned {
            let count = tokio::time::timeout(timeout, sink.write(&buffer[written..aligned]))
                .await
                .map_err(|_| Error::Timeout)??;

            if count == 0 {
                return Err(Error::Io(std::io::Error::from(
                    std::io::ErrorKind::WriteZero,
                )));
            }

            written += count;
        }

        delivered = delivered
            .checked_add(aligned as u64)
            .ok_or(Error::Exhausted("PCM stream length"))?;

        if let Some(events) = events {
            let frames = delivered / frame_bytes as u64;
            let nanos = u128::from(frames)
                .saturating_mul(1_000_000_000)
                .checked_div(u128::from(sample_rate))
                .and_then(|ns| u64::try_from(ns).ok());
            let _ = events.try_send(crate::core::Event::Progress(crate::core::ProgressEvent {
                position: nanos.map(Duration::from_nanos),
                duration: None,
                bytes_processed: delivered,
            }));
        }

        buffer.copy_within(aligned..pending, 0);
        pending -= aligned;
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
async fn absolute_output(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_owned())
    } else {
        let directory = tokio::task::spawn_blocking(std::env::current_dir)
            .await
            .map_err(|_| Error::Task)??;
        Ok(directory.join(path))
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    avg_frame_rate: Option<String>,
    r_frame_rate: Option<String>,
    bit_rate: Option<String>,
    pix_fmt: Option<String>,
    profile: Option<String>,
    channel_layout: Option<String>,
    color_transfer: Option<String>,
    color_primaries: Option<String>,
    color_space: Option<String>,
    tags: Option<std::collections::HashMap<String, String>>,
}

/// One RTP destination. This is explicit consumer-controlled network egress.
/// RTP uses UDP: packet loss is possible and there is no delivery acknowledgement.
pub struct RtpTarget {
    /// Literal socket destination; DNS and URL protocols are not accepted.
    pub address: std::net::SocketAddr,
    /// Negotiated dynamic payload type, in 96..=127.
    pub payload_type: u8,
}
/// RTP encoding policy. At least one track must be selected.
pub struct RtpEncode {
    /// Optional VP8 video destination.
    pub video: Option<RtpTarget>,
    /// Optional Opus audio destination.
    pub audio: Option<RtpTarget>,
    /// Optional input seek for seekable media inputs.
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
    /// or configured media progress inactivity timeout.
    /// Cancellation kills and reaps the child.
    /// Receivers own RTP/RTCP handling; no playback controls are implied by UDP.
    pub async fn rtp(
        &self,
        input: &Path,
        options: &RtpEncode,
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.rtp_input(
            (input.as_os_str().to_owned(), "file,pipe,udp,rtp"),
            options,
            cancel,
            None,
        )
        .await
    }

    /// Encode VP8 and Opus RTP directly from a library-owned
    /// HTTP bridge without creating an intermediate media file.
    ///
    /// The bridge must remain alive until encoding completes.
    /// RTP destinations are explicit consumer-controlled sockets.
    /// Process deadlines and cancellation match the local RTP API.
    #[cfg(feature = "torrent")]
    pub async fn rtp_bridge(
        &self,
        bridge: &crate::torrent::http::Bridge,
        options: &RtpEncode,
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.rtp_input(
            (bridge.url().into(), "http,tcp,udp,rtp"),
            options,
            cancel,
            None,
        )
        .await
    }

    /// Encode a borrowed sequential provider stream to explicit VP8/Opus RTP.
    /// The reader remains caller-owned. Input protocols are restricted to `pipe`
    /// and the existing media-format allowlist; only explicit RTP targets permit
    /// output network access. No temporary input file or complete input buffer is
    /// created. Feeding uses one 8 KiB buffer and applies read/write inactivity
    /// limits alongside the existing media-progress monitor and process budget.
    ///
    /// # Errors
    /// Seeking is rejected before reading or spawning. Invalid options, provider
    /// errors (including provider BrokenPipe), cancellation and inactivity fail
    /// the operation and kill/reap its owned encoder before releasing its permit.
    /// Normal encoder completion stops feeding without requiring provider EOF.
    /// A closed encoder stdin is normal only after observed successful child exit
    /// and valid output processing; nonzero exit or output errors remain failures.
    /// Partial RTP delivery before failure is possible; UDP is not acknowledged.
    pub async fn rtp_reader(
        &self,
        reader: &mut (impl AsyncRead + Unpin + Send),
        options: &RtpEncode,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if options.seek.is_some() {
            return Err(Error::Unsupported("seeking a sequential RTP input"));
        }
        self.rtp_input(("pipe:0".into(), "pipe"), options, cancel, Some(reader))
            .await
    }

    async fn run_rtp_progress(
        &self,
        args: &[OsString],
        cancel: &CancellationToken,
        input_reader: Option<&mut (dyn AsyncRead + Unpin + Send)>,
    ) -> Result<()> {
        let _permit = self.process_permit(cancel).await?;

        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let mut child = Command::new(&self.config.ffmpeg)
            .args(args)
            .stdin(if input_reader.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map(|child| self.track_child(child))?;

        let stdin = child.stdin.take();
        let stdout = child.stdout.take().ok_or(Error::Task)?;
        let stderr = child.stderr.take().ok_or(Error::Task)?;

        let encoder_finished = CancellationToken::new();
        let operation = async {
            tokio::try_join!(
                monitor_rtp_progress(stdout, self.config.timeout),
                feed_stdin(
                    input_reader,
                    stdin,
                    self.config.timeout,
                    cancel,
                    &encoder_finished
                )
            )?;
            Ok(())
        };
        let result = supervise_stream(
            &mut child,
            stderr,
            operation,
            self.config.timeout,
            self.config.stderr_bytes,
            cancel,
            Some(&encoder_finished),
        )
        .await;
        child.finish(&result, false);
        result
    }

    async fn rtp_input(
        &self,
        (input, protocols): (OsString, &str),
        options: &RtpEncode,
        cancel: &CancellationToken,
        input_reader: Option<&mut (dyn AsyncRead + Unpin + Send)>,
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
            if !(96..=127).contains(&target.payload_type)
                || target.address.port() == 0
                || target.address.port() == u16::MAX
            {
                return Err(Error::Invalid("invalid RTP target".into()));
            }
        }
        if let (Some(video), Some(audio)) = (&options.video, &options.audio)
            && video.address.ip() == audio.address.ip()
            && video.address.port().abs_diff(audio.address.port()) <= 1
        {
            return Err(Error::Invalid(
                "overlapping RTP and RTCP destinations".into(),
            ));
        }

        let mut args = words(&[
            "-hide_banner",
            "-v",
            "error",
            "-nostdin",
            "-nostats",
            "-stats_period",
            "0.1",
            "-progress",
            "pipe:1",
            "-protocol_whitelist",
            protocols,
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
        let input = if protocols == "file,pipe,udp,rtp" {
            local_input(Path::new(&input)).await?.into_os_string()
        } else {
            input
        };

        args.push(input);
        for (target, video) in [
            (options.video.as_ref(), true),
            (options.audio.as_ref(), false),
        ] {
            if let Some(target) = target {
                // This output whitelist cannot grant network protocols to pipe:0.
                if input_reader.is_some() {
                    args.extend(words(&["-protocol_whitelist", "udp,rtp"]));
                }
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
        self.run_rtp_progress(&args, cancel, input_reader).await
    }
}

// Only advancing media timestamps renew the deadline.
// Diagnostic traffic, duplicate timestamps and progress heartbeats
// cannot keep a stalled encoder alive indefinitely.
async fn monitor_rtp_progress(mut reader: impl AsyncRead + Unpin, timeout: Duration) -> Result<()> {
    use tokio::time::{Instant, timeout_at};

    const MAX_LINE_BYTES: usize = 4096;

    let mut buffer = Box::new([0_u8; 4096]);
    let mut line = Vec::with_capacity(256);
    let mut last_timestamp = 0_i64;

    let mut deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::Invalid("invalid RTP timeout".into()))?;

    loop {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }

        let count = timeout_at(deadline, reader.read(buffer.as_mut()))
            .await
            .map_err(|_| Error::Timeout)??;

        if count == 0 {
            return Ok(());
        }

        for &byte in &buffer[..count] {
            if byte == b'\n' {
                if let Ok(value) = std::str::from_utf8(&line)
                    && let Some(timestamp) =
                        value.trim_end_matches('\r').strip_prefix("out_time_us=")
                    && let Ok(timestamp) = timestamp.parse::<i64>()
                    && timestamp > last_timestamp
                {
                    last_timestamp = timestamp;

                    deadline = Instant::now()
                        .checked_add(timeout)
                        .ok_or_else(|| Error::Invalid("invalid RTP timeout".into()))?;
                }

                line.clear();
            } else {
                if line.len() >= MAX_LINE_BYTES {
                    return Err(Error::Exhausted("RTP progress line"));
                }

                line.push(byte);
            }
        }
    }
}

async fn ensure_destination_missing(path: &Path) -> Result<()> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "conversion destination already exists",
        )
        .into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

struct StagedOutput {
    directory: Option<tempfile::TempDir>,
    path: PathBuf,
}
impl StagedOutput {
    async fn new(parent: PathBuf) -> Result<Self> {
        let directory = tokio::task::spawn_blocking(move || {
            tempfile::Builder::new()
                .prefix(".streamforge-rs-convert-")
                .tempdir_in(parent)
        })
        .await
        .map_err(|_| Error::Task)??;
        let path = directory.path().to_owned();
        Ok(Self {
            directory: Some(directory),
            path,
        })
    }
    fn path(&self) -> &Path {
        &self.path
    }
    async fn close(mut self) -> Result<()> {
        if let Some(directory) = self.directory.take() {
            tokio::task::spawn_blocking(move || directory.close())
                .await
                .map_err(|_| Error::Task)??;
        }
        Ok(())
    }
}
impl Drop for StagedOutput {
    fn drop(&mut self) {
        if let Some(directory) = self.directory.take() {
            // Disable synchronous TempDir Drop before scheduling best-effort I/O.
            let path = directory.keep();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn_blocking(move || {
                    let _ = std::fs::remove_dir_all(path);
                });
            } else {
                let _ = std::thread::Builder::new()
                    .name("streamforge-output-cleanup".into())
                    .spawn(move || {
                        let _ = std::fs::remove_dir_all(path);
                    });
            }
        }
    }
}

/// Owned loopback RTP/RTCP destinations for FFmpeg encoding.
#[cfg(feature = "rtp")]
pub mod rtp_output;

/// Supervised mixed VP8-RTP + live-gain PCM-to-Opus-RTP sessions.
#[cfg(feature = "rtp")]
pub mod mixed_av;

#[cfg(test)]
mod rtp_progress_tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn rtp_progress_advancing_timestamps_renew_deadline() {
        let (mut writer, reader) = tokio::io::duplex(4096);

        let timeout = Duration::from_millis(250);
        let started = std::time::Instant::now();

        let (result, ()) = tokio::join!(monitor_rtp_progress(reader, timeout), async {
            for timestamp in 1..=8 {
                writer
                    .write_all(format!("out_time_us={timestamp}\nprogress=continue\n").as_bytes())
                    .await
                    .unwrap();

                tokio::time::sleep(Duration::from_millis(75)).await;
            }

            writer.shutdown().await.unwrap();
        });

        result.unwrap();

        assert!(started.elapsed() > timeout * 2);
    }

    #[tokio::test]
    async fn rtp_progress_duplicate_timestamps_do_not_renew_deadline() {
        let (mut writer, reader) = tokio::io::duplex(4096);

        let timeout = Duration::from_millis(200);

        let (result, ()) = tokio::join!(monitor_rtp_progress(reader, timeout), async {
            for _ in 0..20 {
                if writer
                    .write_all(b"out_time_us=100\nprogress=continue\n")
                    .await
                    .is_err()
                {
                    break;
                }

                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });

        assert!(matches!(result, Err(Error::Timeout)));
    }

    #[tokio::test]
    async fn rtp_progress_silent_source_times_out() {
        let (_writer, reader) = tokio::io::duplex(4096);

        let result = monitor_rtp_progress(reader, Duration::from_millis(100)).await;

        assert!(matches!(result, Err(Error::Timeout)));
    }

    #[tokio::test]
    async fn rtp_progress_rejects_oversized_lines() {
        let data = vec![b'x'; 4097];

        let result = monitor_rtp_progress(data.as_slice(), Duration::from_secs(1)).await;

        assert!(matches!(result, Err(Error::Exhausted(_))));
    }

    #[tokio::test]
    async fn rtp_progress_accepts_fragmented_reports() {
        let (mut writer, reader) = tokio::io::duplex(4096);

        let timeout = Duration::from_millis(300);

        let (result, ()) = tokio::join!(monitor_rtp_progress(reader, timeout), async {
            for timestamp in 1..=6 {
                writer.write_all(b"out_time_").await.unwrap();

                tokio::time::sleep(Duration::from_millis(30)).await;

                writer
                    .write_all(format!("us={timestamp}\r\n").as_bytes())
                    .await
                    .unwrap();

                tokio::time::sleep(Duration::from_millis(80)).await;
            }

            writer.shutdown().await.unwrap();
        });

        result.unwrap();
    }
}

/// Validated hardware inventory, bounded probes and controlled encoder selection.
pub mod hardware;

/// Bounded incremental Ogg/Opus framing and presentation timing.
pub mod ogg_opus;

/// Bounded raw Opus packet decoding to target-rate signed 16-bit PCM.
pub mod opus_decode;

/// Controlled live Opus encoding and bounded compressed-packet delivery.
pub mod opus_stream;

/// Explicit typed raw PCM conversion, resampling and Opus encoding.
pub mod pcm_convert;

/// Optional in-process native FFmpeg backend using maintained C bindings (`libav*`).
#[cfg(feature = "ffmpeg-native")]
pub mod native;

#[cfg(all(test, unix))]
mod resource_tests {
    use super::*;

    #[tokio::test]
    async fn simulated_executable_timeout_and_nonzero_exit_are_reaped() {
        let api = Ffmpeg::new(Config {
            timeout: Duration::from_millis(100),
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            api.run(
                OsStr::new("/bin/sleep"),
                &words(&["30"]),
                &CancellationToken::new()
            )
            .await,
            Err(Error::Timeout)
        ));
        assert!(
            api.run(OsStr::new("/usr/bin/false"), &[], &CancellationToken::new())
                .await
                .is_err()
        );
        let stats = api.resources();
        assert_eq!(stats.started, 2);
        assert_eq!(stats.reaped, 2);
        assert_eq!(stats.timed_out, 1);
        assert_eq!(stats.failed, 1);
        assert_eq!(stats.reaping_unconfirmed, 0);
        assert_eq!(stats.owned_child_handles, 0);
    }
}
