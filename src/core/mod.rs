//! Provider-independent media contracts, cancellation and resource ownership.
//!
//! Budgets account for logical reservations, not process RSS. Dropping a session
//! cancels it; call [`Session::shutdown`] to join tasks and observe failures.
use std::{
    collections::VecDeque,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncSeek},
    sync::mpsc,
    task::JoinHandle,
};
pub use tokio_util::sync::CancellationToken;

/// A toolkit operation result.
pub type Result<T> = std::result::Result<T, Error>;
/// Failures retain their category without exposing provider implementation types.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Invalid input or configuration.
    #[error("invalid input: {0}")]
    Invalid(String),
    /// A configured resource budget was exhausted.
    #[error("resource exhausted: {0}")]
    Exhausted(&'static str),
    /// Cooperative cancellation was requested.
    #[error("operation cancelled")]
    Cancelled,
    /// An operation exceeded its deadline.
    #[error("operation timed out")]
    Timeout,
    /// The requested operation is not supported by this input.
    #[error("unsupported operation: {0}")]
    Unsupported(&'static str),
    /// Filesystem or transport failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// An upstream operation failed. Diagnostics must not contain credentials.
    #[error("provider failed: {0}")]
    Provider(String),
    /// An owned task failed or panicked.
    #[error("owned task failed")]
    Task,
}
/// A source location; URLs and magnets are intentionally not Debug formatted.
#[derive(Clone)]
#[non_exhaustive]
pub enum Source {
    /// Consumer-owned local file, never removed by the toolkit.
    Local(PathBuf),
    /// HTTP(S) location, subject to provider network policy.
    Http(url::Url),
    /// Magnet URI, subject to torrent discovery policy.
    Torrent(String),
    /// Custom source routed deterministically by normalized lowercase scheme
    /// to a consumer-registered [`SourceProvider`].
    Custom {
        /// Validated lowercase RFC 3986 scheme (excluding built-in `file`, `http`, `https`, `magnet`).
        scheme: String,
        /// Provider-interpreted resource identifier (never Debug-formatted to avoid leaking credentials).
        uri: String,
    },
}
impl Source {
    /// Validate a custom provider scheme: 1..=64 ASCII chars matching
    /// `[a-z][a-z0-9+.-]*`, and not a built-in scheme (`file`, `http`, `https`, `magnet`).
    pub fn validate_custom_scheme(scheme: &str) -> Result<String> {
        if scheme.is_empty() || scheme.len() > 64 {
            return Err(Error::Invalid(
                "custom source scheme must be 1..=64 characters".into(),
            ));
        }
        let normalized = scheme.to_ascii_lowercase();
        let mut bytes = normalized.bytes();
        let first = bytes.next().unwrap_or(0);
        if !first.is_ascii_lowercase()
            || !bytes.all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.')
            })
        {
            return Err(Error::Invalid("invalid custom source scheme syntax".into()));
        }
        if matches!(normalized.as_str(), "file" | "http" | "https" | "magnet") {
            return Err(Error::Invalid(
                "cannot override built-in source scheme".into(),
            ));
        }
        Ok(normalized)
    }

    /// Construct a validated [`Source::Custom`].
    pub fn custom(scheme: impl AsRef<str>, uri: impl Into<String>) -> Result<Self> {
        let scheme = Self::validate_custom_scheme(scheme.as_ref())?;
        let uri = uri.into();
        if uri.is_empty() {
            return Err(Error::Invalid("custom source URI must not be empty".into()));
        }
        Ok(Self::Custom { scheme, uri })
    }
}
/// Reader capabilities are established by the provider, not inferred from a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    /// Whether arbitrary byte seeking is supported.
    pub seekable: bool,
    /// Known exact byte length, when available.
    pub length: Option<u64>,
}
/// Exact rational frame rate (`numerator / denominator` frames per second).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameRate {
    /// Positive frame-rate numerator.
    pub numerator: u32,
    /// Positive frame-rate denominator.
    pub denominator: u32,
}
impl FrameRate {
    /// Construct a validated positive rational frame rate, rejecting zero values.
    pub fn new(numerator: u32, denominator: u32) -> Option<Self> {
        if numerator == 0 || denominator == 0 {
            return None;
        }
        Some(Self {
            numerator,
            denominator,
        })
    }
    /// Parse an FFmpeg/FFprobe rational string such as `"30000/1001"` or `"25"`.
    /// Rejects `"0/0"`, zero numerators/denominators, negative values, and overflow.
    pub fn parse_rational(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some((num_str, den_str)) = trimmed.split_once('/') {
            let num = num_str.trim().parse::<u32>().ok()?;
            let den = den_str.trim().parse::<u32>().ok()?;
            Self::new(num, den)
        } else {
            let num = trimmed.parse::<u32>().ok()?;
            Self::new(num, 1)
        }
    }
    /// Floating-point frames per second.
    pub fn as_f64(self) -> f64 {
        f64::from(self.numerator) / f64::from(self.denominator)
    }
}
/// Color and HDR signaling metadata for a video stream.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HdrMetadata {
    /// Reported color transfer characteristic (for example `"smpte2084"`, `"arib-std-b67"`, `"bt709"`).
    pub color_transfer: Option<String>,
    /// Reported color primaries (for example `"bt2020"`, `"bt709"`).
    pub color_primaries: Option<String>,
    /// Reported color space / matrix coefficients (for example `"bt2020nc"`, `"bt709"`).
    pub color_space: Option<String>,
    /// `true` when the reported transfer characteristic indicates HDR (PQ `smpte2084` or HLG `arib-std-b67`).
    pub is_hdr: bool,
}
impl HdrMetadata {
    /// Build HDR metadata from optional color strings; returns `None` when all fields are absent.
    pub fn from_color_fields(
        color_transfer: Option<String>,
        color_primaries: Option<String>,
        color_space: Option<String>,
    ) -> Option<Self> {
        let clean = |v: Option<String>| {
            v.map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("unknown"))
        };
        let color_transfer = clean(color_transfer);
        let color_primaries = clean(color_primaries);
        let color_space = clean(color_space);
        if color_transfer.is_none() && color_primaries.is_none() && color_space.is_none() {
            return None;
        }
        let is_hdr = color_transfer.as_deref().is_some_and(|t| {
            t.eq_ignore_ascii_case("smpte2084") || t.eq_ignore_ascii_case("arib-std-b67")
        });
        Some(Self {
            color_transfer,
            color_primaries,
            color_space,
            is_hdr,
        })
    }
}
/// A media stream discovered by probing.
///
/// Unknown or unreported properties remain `None` rather than fabricated defaults.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MediaTrack {
    /// Stream index in the container.
    pub index: u32,
    /// Codec name reported by the probe.
    pub codec: Option<String>,
    /// Audio, video, subtitle, data, or another reported stream type.
    pub kind: String,
    /// Video width in pixels.
    pub width: Option<u32>,
    /// Video height in pixels.
    pub height: Option<u32>,
    /// Audio sample rate in Hz.
    pub sample_rate: Option<u32>,
    /// Audio channel count.
    pub channels: Option<u16>,
    /// Rational video frame rate, when reported and valid.
    pub frame_rate: Option<FrameRate>,
    /// Stream bitrate in bits per second, when reported and positive.
    pub bitrate: Option<u64>,
    /// Video pixel format name (for example `"yuv420p"`, `"yuv420p10le"`).
    pub pixel_format: Option<String>,
    /// Stream language tag (for example `"eng"`, `"por"`), when reported.
    pub language: Option<String>,
    /// Codec profile name (for example `"High"`, `"Main 10"`, `"LC"`).
    pub profile: Option<String>,
    /// Video color/HDR signaling metadata, when reported.
    pub hdr: Option<HdrMetadata>,
    /// Audio channel layout name (for example `"stereo"`, `"5.1"`).
    pub channel_layout: Option<String>,
}
/// Unified container metadata; unknown values stay unknown.
#[derive(Debug, Clone, PartialEq)]
pub struct Metadata {
    /// Container names reported by the probe.
    pub container: Option<String>,
    /// Finite nonnegative duration, if reported.
    pub duration: Option<Duration>,
    /// All reported streams.
    pub tracks: Vec<MediaTrack>,
}
/// Object-safe seekable async reader contract.
pub trait SeekableRead: AsyncRead + AsyncSeek + Unpin + Send {}
impl<T: AsyncRead + AsyncSeek + Unpin + Send> SeekableRead for T {}
/// An owned reader explicitly models sequential inputs.
pub enum Reader {
    /// Sequential input; seeking is unavailable.
    Sequential(Box<dyn AsyncRead + Unpin + Send>),
    /// Random-access input.
    Seekable(Box<dyn SeekableRead>),
}
/// An opened source owns its reader and accurately states capabilities.
pub struct OpenedSource {
    /// Reader ownership transfers to the caller.
    pub reader: Reader,
    /// Capabilities of this specific opened input.
    pub capabilities: Capabilities,
}
/// Future used by provider extensions.
pub type OpenFuture<'a> = Pin<Box<dyn Future<Output = Result<OpenedSource>> + Send + 'a>>;
/// Optional source adapters implement this without changing core.
pub trait SourceProvider: Send + Sync {
    /// Open a source. Return errors for unsupported locations, limits or cancellation.
    fn open<'a>(&'a self, source: &'a Source, cancel: &'a CancellationToken) -> OpenFuture<'a>;
}
/// Local files use Tokio filesystem I/O and retain consumer ownership.
pub struct LocalProvider;
impl SourceProvider for LocalProvider {
    fn open<'a>(&'a self, source: &'a Source, cancel: &'a CancellationToken) -> OpenFuture<'a> {
        Box::pin(async move {
            let Source::Local(path) = source else {
                return Err(Error::Unsupported("local files only"));
            };
            tokio::select! { biased;
                () = cancel.cancelled() => Err(Error::Cancelled),
                result = async {
                    let file = tokio::fs::File::open(path).await?;
                    let metadata = file.metadata().await?;
                    if !metadata.is_file() { return Err(Error::Invalid("input is not a regular file".into())); }
                    Ok(OpenedSource { reader: Reader::Seekable(Box::new(file)), capabilities: Capabilities {seekable: true, length: Some(metadata.len())} })
                } => result
            }
        })
    }
}
/// Shared admission budget. Reservations release automatically on Drop.
#[derive(Clone)]
pub struct Budget(Arc<BudgetInner>);
struct BudgetInner {
    limit: u64,
    used: AtomicU64,
    label: &'static str,
}
impl Budget {
    /// Create a logical budget, including a zero budget that rejects all nonzero work.
    pub fn new(label: &'static str, limit: u64) -> Self {
        Self(Arc::new(BudgetInner {
            limit,
            used: AtomicU64::new(0),
            label,
        }))
    }
    /// Reserve before allocating. Overflow and exhaustion return `Error::Exhausted`.
    pub fn reserve(&self, amount: u64) -> Result<Reservation> {
        self.0
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(amount)
                    .filter(|next| *next <= self.0.limit)
            })
            .map_err(|_| Error::Exhausted(self.0.label))?;
        Ok(Reservation {
            budget: self.clone(),
            amount,
        })
    }
    /// Current logical reserved units, not physical memory or disk usage.
    pub fn used(&self) -> u64 {
        self.0.used.load(Ordering::Acquire)
    }
    /// Maximum units permitted.
    pub fn limit(&self) -> u64 {
        self.0.limit
    }
}
/// Unique resource permit. It cannot be cloned or released twice.
pub struct Reservation {
    budget: Budget,
    amount: u64,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.0.used.fetch_sub(self.amount, Ordering::AcqRel);
    }
}
/// Safe, finite failure categories for [`FailureEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailureCategory {
    /// Invalid input or configuration.
    Invalid,
    /// Resource budget exhausted.
    Exhausted,
    /// Cooperative cancellation.
    Cancelled,
    /// Deadline or inactivity timeout.
    Timeout,
    /// Unsupported operation or unconfigured backend.
    Unsupported,
    /// Filesystem or transport I/O error.
    Io,
    /// Upstream media or transport provider error.
    Provider,
    /// Owned background task failure or panic.
    Task,
}
impl FailureCategory {
    /// Map a toolkit [`Error`] into its finite failure category.
    pub fn from_error(error: &Error) -> Self {
        match error {
            Error::Invalid(_) => Self::Invalid,
            Error::Exhausted(_) => Self::Exhausted,
            Error::Cancelled => Self::Cancelled,
            Error::Timeout => Self::Timeout,
            Error::Unsupported(_) => Self::Unsupported,
            Error::Io(_) => Self::Io,
            Error::Provider(_) => Self::Provider,
            Error::Task => Self::Task,
        }
    }
}
/// Buffering observation emitted when a reader or pipeline tracks buffered bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferingEvent {
    /// Currently buffered bytes available for immediate consumption.
    pub buffered_bytes: u64,
    /// Target buffer threshold in bytes, when configured or known.
    pub target_bytes: Option<u64>,
    /// Whether the buffer currently meets the readiness threshold.
    pub ready: bool,
}
/// Media or byte progress observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressEvent {
    /// Media presentation position, when observed by the backend.
    pub position: Option<Duration>,
    /// Known total media duration, when available.
    pub duration: Option<Duration>,
    /// Cumulative payload bytes processed so far.
    pub bytes_processed: u64,
}
/// Recovery attempt or completion observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryEvent {
    /// 1-based attempt number.
    pub attempt: u32,
    /// Configured maximum attempts, when bounded.
    pub max_attempts: Option<u32>,
    /// Short, credential-free diagnostic reason.
    pub reason: String,
    /// `true` when recovery succeeded; `false` when a retry is being scheduled.
    pub recovered: bool,
}
/// Failure observation emitted by a backend or session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureEvent {
    /// Finite error category.
    pub category: FailureCategory,
    /// Credential-free diagnostic summary.
    pub message: String,
    /// Whether this failure terminated the operation.
    pub terminal: bool,
}
/// Quality adaptation observation emitted when an encoder or policy changes quality.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualityChangeEvent {
    /// Previous target video bitrate in bits per second, when known.
    pub previous_bitrate_bps: Option<u64>,
    /// New target video bitrate in bits per second, when applicable.
    pub bitrate_bps: Option<u64>,
    /// Output width in pixels, when applicable.
    pub width: Option<u32>,
    /// Output height in pixels, when applicable.
    pub height: Option<u32>,
    /// Short reason for the quality transition.
    pub reason: String,
}
/// Bounded lifecycle events. Terminal operation errors also return directly.
///
/// Marked `#[non_exhaustive]` so future lifecycle events can be added without
/// breaking downstream matches.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// Work started.
    Started,
    /// A source seek completed at the given byte offset.
    Seeked(u64),
    /// Buffering state updated.
    Buffering(BufferingEvent),
    /// Processing or playback progress advanced.
    Progress(ProgressEvent),
    /// A bounded recovery attempt was scheduled or succeeded.
    Recovery(RecoveryEvent),
    /// An operation or stage failed.
    Failed(FailureEvent),
    /// Output quality parameters changed.
    QualityChanged(QualityChangeEvent),
    /// Work finished and resources were released.
    Stopped,
}
impl Event {
    /// Returns `true` for terminal lifecycle events that must never be silently dropped.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Stopped | Self::Failed(FailureEvent { terminal: true, .. })
        )
    }
}
/// Cancellation-aware bounded event sender.
///
/// Uses a bounded Tokio channel. [`Self::send`] applies lossless backpressure
/// until capacity is available or cancellation fires. [`Self::send_with_timeout`]
/// and [`Self::send_terminal`] bound delivery by both cancellation and an explicit
/// deadline so slow or absent consumers cannot deadlock media operations.
/// [`Self::try_send`] sheds only non-terminal events when full and records every
/// shed event in [`Self::dropped_non_terminal`]; failed terminal deliveries are
/// never silently discarded and are counted in [`Self::failed_terminal`].
#[derive(Clone)]
pub struct Events {
    tx: mpsc::Sender<Event>,
    dropped_non_terminal: Arc<AtomicU64>,
    failed_terminal: Arc<AtomicU64>,
}
impl Events {
    /// Default upper bound for terminal lifecycle event delivery when a caller
    /// does not drain the event channel promptly.
    pub const DEFAULT_TERMINAL_TIMEOUT: Duration = Duration::from_secs(2);

    /// Create a bounded queue. Zero capacity returns a configuration error.
    pub fn channel(capacity: usize) -> Result<(Self, mpsc::Receiver<Event>)> {
        if capacity == 0 || capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::Invalid("event capacity must be positive".into()));
        }
        let (tx, rx) = mpsc::channel(capacity);
        Ok((
            Self {
                tx,
                dropped_non_terminal: Arc::new(AtomicU64::new(0)),
                failed_terminal: Arc::new(AtomicU64::new(0)),
            },
            rx,
        ))
    }
    /// Wait for capacity or cancellation; receiver closure is an explicit error.
    pub async fn send(&self, event: Event, cancel: &CancellationToken) -> Result<()> {
        let terminal = event.is_terminal();
        let outcome = tokio::select! { biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            result = self.tx.send(event) => result.map_err(|_| Error::Unsupported("event receiver closed"))
        };
        if terminal && outcome.is_err() {
            self.failed_terminal.fetch_add(1, Ordering::Relaxed);
        }
        outcome
    }
    /// Wait for capacity up to `timeout` or until `cancel` fires.
    ///
    /// Returns `Err(Error::Cancelled)` on cancellation, `Err(Error::Timeout)`
    /// when `timeout` elapses while the bounded queue remains full, and
    /// `Err(Error::Unsupported)` when the receiver is closed. Failed deliveries
    /// of terminal events are recorded in [`Self::failed_terminal`].
    pub async fn send_with_timeout(
        &self,
        event: Event,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let terminal = event.is_terminal();
        let outcome = tokio::select! { biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            result = tokio::time::timeout(timeout, self.tx.send(event)) => match result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err(Error::Unsupported("event receiver closed")),
                Err(_) => Err(Error::Timeout),
            }
        };
        if terminal && outcome.is_err() {
            self.failed_terminal.fetch_add(1, Ordering::Relaxed);
        }
        outcome
    }
    /// Deliver a terminal lifecycle event without risking an unbounded deadlock.
    ///
    /// If `cancel` is already triggered (for example, when reporting a terminal
    /// cancellation failure), attempts a non-blocking enqueue via [`Self::try_send`]
    /// so available capacity is still used without blocking. Otherwise waits up
    /// to `timeout` or until `cancel` fires via [`Self::send_with_timeout`].
    /// Any delivery failure is recorded in [`Self::failed_terminal`].
    pub async fn send_terminal(
        &self,
        event: Event,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if cancel.is_cancelled() {
            self.try_send(event).map(|_| ())
        } else {
            self.send_with_timeout(event, timeout, cancel).await
        }
    }
    /// Attempt to enqueue an event without waiting.
    ///
    /// When the bounded queue is full:
    /// - Non-terminal events are shed, [`Self::dropped_non_terminal`] is incremented,
    ///   and `Ok(false)` is returned.
    /// - Terminal events are never silently dropped: [`Self::failed_terminal`] is
    ///   incremented and `Err(Error::Exhausted)` is returned.
    pub fn try_send(&self, event: Event) -> Result<bool> {
        let terminal = event.is_terminal();
        match self.tx.try_send(event) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                if terminal {
                    self.failed_terminal.fetch_add(1, Ordering::Relaxed);
                }
                Err(Error::Unsupported("event receiver closed"))
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                if terminal {
                    self.failed_terminal.fetch_add(1, Ordering::Relaxed);
                    Err(Error::Exhausted("event queue full for terminal event"))
                } else {
                    self.dropped_non_terminal.fetch_add(1, Ordering::Relaxed);
                    Ok(false)
                }
            }
        }
    }
    /// Total number of non-terminal events shed by [`Self::try_send`] due to backpressure.
    pub fn dropped_non_terminal(&self) -> u64 {
        self.dropped_non_terminal.load(Ordering::Relaxed)
    }
    /// Total number of terminal lifecycle events whose delivery failed due to
    /// saturation timeout, cancellation, or a closed receiver.
    pub fn failed_terminal(&self) -> u64 {
        self.failed_terminal.load(Ordering::Relaxed)
    }
}
/// Run a future under an operation deadline and cooperative cancellation.
/// Dropping the future must be safe; subprocess owners must perform their own reaping.
pub async fn bounded<T>(
    cancel: &CancellationToken,
    deadline: Duration,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let end = tokio::time::Instant::now()
        .checked_add(deadline)
        .ok_or_else(|| Error::Invalid("deadline exceeds clock range".into()))?;
    tokio::select! { biased;
        () = cancel.cancelled() => Err(Error::Cancelled),
        result = tokio::time::timeout_at(end, work) => result.map_err(|_| Error::Timeout)?
    }
}
const MAX_SESSION_RECORDED_ERRORS: usize = 64;

struct AbortOnDrop<T>(Option<JoinHandle<T>>);
impl<T> AbortOnDrop<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self(Some(handle))
    }
    fn handle_mut(&mut self) -> Option<&mut JoinHandle<T>> {
        self.0.as_mut()
    }
    fn disarm(&mut self) {
        self.0 = None;
    }
}
impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Owns a bounded number of active tasks and their cancellation tree.
///
/// Completed tasks are reaped automatically on [`Self::spawn`] and explicitly
/// via [`Self::reap`], so `max_tasks` bounds concurrent active tasks rather
/// than the lifetime total. Task failures and panics are preserved in a bounded
/// queue so history never grows without limit.
pub struct Session {
    cancel: CancellationToken,
    tasks: Vec<JoinHandle<Result<()>>>,
    errors: VecDeque<Error>,
    dropped_errors: u64,
    max_tasks: usize,
}
impl Session {
    /// Create a task owner. Zero permits cancellation-only sessions.
    pub fn new(max_tasks: usize) -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: Vec::new(),
            errors: VecDeque::new(),
            dropped_errors: 0,
            max_tasks,
        }
    }
    /// Child token for owned work; cancelling it does not cancel siblings.
    pub fn token(&self) -> CancellationToken {
        self.cancel.child_token()
    }
    fn record_error(&mut self, error: Error) {
        if self.errors.len() < MAX_SESSION_RECORDED_ERRORS {
            self.errors.push_back(error);
        } else {
            self.dropped_errors = self.dropped_errors.saturating_add(1);
        }
    }
    /// Reap all completed task handles, freeing active slots and preserving
    /// any task errors or panics in the bounded error queue.
    ///
    /// Returns the number of completed tasks reaped.
    pub fn reap(&mut self) -> usize {
        let mut reaped = 0usize;
        let mut idx = 0usize;
        let mut cx = Context::from_waker(Waker::noop());
        while idx < self.tasks.len() {
            if self.tasks[idx].is_finished() {
                match Pin::new(&mut self.tasks[idx]).poll(&mut cx) {
                    Poll::Ready(join_result) => {
                        self.tasks.swap_remove(idx);
                        reaped += 1;
                        let outcome = join_result.map_err(|_| Error::Task).and_then(|r| r);
                        if let Err(err) = outcome {
                            self.record_error(err);
                        }
                        continue;
                    }
                    Poll::Pending => {}
                }
            }
            idx += 1;
        }
        reaped
    }
    /// Reap completed tasks and return the current number of active tasks.
    pub fn active_tasks(&mut self) -> usize {
        self.reap();
        self.tasks.len()
    }
    /// Drain all errors recorded from previously reaped tasks.
    pub fn take_errors(&mut self) -> Vec<Error> {
        self.reap();
        self.errors.drain(..).collect()
    }
    /// Number of reaped task errors discarded because the bounded error queue was full.
    pub fn dropped_errors(&self) -> u64 {
        self.dropped_errors
    }
    /// Spawn admitted work after reaping any completed tasks to reclaim slots.
    /// Returns exhaustion before spawning; tasks must observe the supplied token.
    pub fn spawn<F, Fut>(&mut self, work: F) -> Result<()>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.reap();
        if self.tasks.len() >= self.max_tasks {
            return Err(Error::Exhausted("session tasks"));
        }
        self.tasks.push(tokio::spawn(work(self.token())));
        Ok(())
    }
    /// Cancel, await all work, abort unresponsive tasks at the shared deadline,
    /// and return the first task failure or timeout. All handles are joined.
    ///
    /// If the returned future is dropped before completion, both the currently
    /// awaited task and all remaining owned tasks are cancelled and aborted so
    /// no tasks are left detached.
    pub async fn shutdown(mut self, timeout: Duration) -> Result<()> {
        self.reap();
        self.cancel.cancel();
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Invalid("shutdown deadline exceeds clock range".into()))?;
        let mut error = self.errors.pop_front();
        while let Some(task) = self.tasks.pop() {
            let mut guard = AbortOnDrop::new(task);
            let Some(handle) = guard.handle_mut() else {
                continue;
            };
            let result = match tokio::time::timeout_at(deadline, &mut *handle).await {
                Ok(result) => {
                    guard.disarm();
                    result.map_err(|_| Error::Task).and_then(|r| r)
                }
                Err(_) => {
                    handle.abort();
                    let _ = handle.await;
                    guard.disarm();
                    Err(Error::Timeout)
                }
            };
            if error.is_none() {
                error = result.err();
            }
        }
        error.map_or(Ok(()), Err)
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        self.cancel.cancel();
        for task in &self.tasks {
            task.abort();
        }
    }
}
