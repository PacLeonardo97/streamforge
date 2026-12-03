//! Provider-independent media contracts, cancellation and resource ownership.
//!
//! Budgets account for logical reservations, not process RSS. Dropping a session
//! cancels it; call [`Session::shutdown`] to join tasks and observe failures.
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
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
pub enum Source {
    /// Consumer-owned local file, never removed by the toolkit.
    Local(PathBuf),
    /// HTTP(S) location, subject to provider network policy.
    Http(url::Url),
    /// Magnet URI, subject to torrent discovery policy.
    Torrent(String),
}
/// Reader capabilities are established by the provider, not inferred from a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    /// Whether arbitrary byte seeking is supported.
    pub seekable: bool,
    /// Known exact byte length, when available.
    pub length: Option<u64>,
}
/// A media stream discovered by probing.
#[derive(Debug, Clone, PartialEq)]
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
/// Bounded lifecycle events. Terminal operation errors also return directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// Work started.
    Started,
    /// A source seek completed.
    Seeked(u64),
    /// Work finished and resources were released.
    Stopped,
}
/// Cancellation-aware bounded event sender.
#[derive(Clone)]
pub struct Events(mpsc::Sender<Event>);
impl Events {
    /// Create a bounded queue. Zero capacity returns a configuration error.
    pub fn channel(capacity: usize) -> Result<(Self, mpsc::Receiver<Event>)> {
        if capacity == 0 || capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::Invalid("event capacity must be positive".into()));
        }
        let (tx, rx) = mpsc::channel(capacity);
        Ok((Self(tx), rx))
    }
    /// Wait for capacity or cancellation; receiver closure is an explicit error.
    pub async fn send(&self, event: Event, cancel: &CancellationToken) -> Result<()> {
        tokio::select! { biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            result = self.0.send(event) => result.map_err(|_| Error::Unsupported("event receiver closed"))
        }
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
/// Owns a bounded number of tasks and their cancellation tree.
pub struct Session {
    cancel: CancellationToken,
    tasks: Vec<JoinHandle<Result<()>>>,
    max_tasks: usize,
}
impl Session {
    /// Create a task owner. Zero permits cancellation-only sessions.
    pub fn new(max_tasks: usize) -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: Vec::new(),
            max_tasks,
        }
    }
    /// Child token for owned work; cancelling it does not cancel siblings.
    pub fn token(&self) -> CancellationToken {
        self.cancel.child_token()
    }
    /// Spawn admitted work. Completed handles are retained until shutdown.
    /// Returns exhaustion before spawning; tasks must observe the supplied token.
    pub fn spawn<F, Fut>(&mut self, work: F) -> Result<()>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        if self.tasks.len() >= self.max_tasks {
            return Err(Error::Exhausted("session tasks"));
        }
        self.tasks.push(tokio::spawn(work(self.token())));
        Ok(())
    }
    /// Cancel, await all work, abort unresponsive tasks at the shared deadline,
    /// and return the first task failure or timeout. All handles are joined.
    pub async fn shutdown(mut self, timeout: Duration) -> Result<()> {
        self.cancel.cancel();
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Invalid("shutdown deadline exceeds clock range".into()))?;
        let mut error = None;
        for mut task in self.tasks.drain(..) {
            let result = match tokio::time::timeout_at(deadline, &mut task).await {
                Ok(result) => result.map_err(|_| Error::Task).and_then(|r| r),
                Err(_) => {
                    task.abort();
                    let _ = task.await;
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

/// Allowlist-pinned HTTP(S) source provider, enabled by the http feature.
#[cfg(feature = "http")]
pub mod http;
