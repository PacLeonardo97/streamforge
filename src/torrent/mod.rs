//! librqbit-backed torrent inputs with explicit ownership and logical RAM admission.
//! Supports whole-payload storage and bounded progressive piece storage.
//! Progressive mode downloads pieces requested by active reader windows.
//! No media files are written to disk. Logical allocation accounting is not RSS.
pub mod cache;
/// Shared immutable destination policy and controlled DNS resolver contracts.
pub mod policy {
    pub use streamforge_librqbit_core::network_policy::{
        Destination, NetworkPolicy, ResolveFuture, Resolver, Traffic,
    };
}

/// Explicit bootstrap-contact checkpoint configuration.
pub mod dht;
/// Bounded in-memory/file stores for optional public DHT contacts.
pub mod dht_store;
pub mod http;
pub mod progressive;
mod read_metrics;
mod storage;
use crate::core::{Budget, CancellationToken, Error, Reader, Result};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, DhtSessionConfig, ManagedTorrent, Session,
    SessionOptions, api::TorrentIdOrHash, storage::StorageFactoryExt,
};
use std::{
    collections::HashSet,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
/// Parsed v1 magnet. Deliberately omits Debug to avoid tracker credential logging.
pub struct Magnet {
    /// Canonical lowercase 40-character BTIH.
    pub hash: String,
    /// Optional display name.
    pub name: Option<String>,
    /// Optional positive size declared by the magnet's xl parameter.
    /// This is an untrusted hint, not verified torrent metadata.
    pub exact_length: Option<u64>,
    /// Tracker URLs, not automatically trusted.
    pub trackers: Vec<String>,
}
impl Magnet {
    /// Parse hex/base32 v1 magnets with bounded URI and tracker counts.
    /// Conflicting hashes, malformed hashes and unsupported trackers are rejected.
    pub fn parse(raw: &str) -> Result<Self> {
        let raw = raw.trim();
        if raw.len() > 8192 {
            return Err(Error::Exhausted("magnet bytes"));
        }
        let url = url::Url::parse(raw).map_err(|_| Error::Invalid("invalid magnet URI".into()))?;
        if url.scheme() != "magnet" {
            return Err(Error::Invalid("expected magnet URI".into()));
        }
        let mut hash = None;
        let mut name = None;
        let mut exact_length = None;
        let mut trackers = Vec::new();
        for (key, value) in url.query_pairs() {
            match key.as_ref() {
                "xt" => {
                    let prefix = value
                        .get(..9)
                        .ok_or_else(|| Error::Invalid("invalid BTIH".into()))?;
                    if !prefix.eq_ignore_ascii_case("urn:btih:") {
                        return Err(Error::Invalid("only v1 BTIH is supported".into()));
                    }
                    let normalized = normalize_hash(&value[9..])?;
                    if hash.as_ref().is_some_and(|h| h != &normalized) {
                        return Err(Error::Invalid("conflicting BTIH values".into()));
                    }
                    hash = Some(normalized);
                }
                "dn" => {
                    let cleaned = value.trim();
                    if !cleaned.is_empty() {
                        name = Some(cleaned.to_owned());
                    }
                }
                "xl" => {
                    if let Ok(length) = value.parse::<u64>()
                        && length > 0
                    {
                        exact_length = Some(length);
                    }
                }
                "tr" => {
                    if trackers.len() >= 32 {
                        return Err(Error::Exhausted("tracker count"));
                    }
                    let tracker = url::Url::parse(&value)
                        .map_err(|_| Error::Invalid("invalid tracker".into()))?;
                    if !matches!(tracker.scheme(), "http" | "https" | "udp") {
                        return Err(Error::Invalid("unsupported tracker protocol".into()));
                    }
                    trackers.push(value.into_owned());
                }
                _ => {}
            }
        }
        Ok(Self {
            hash: hash.ok_or_else(|| Error::Invalid("missing BTIH".into()))?,
            name,
            exact_length,
            trackers,
        })
    }
    /// Canonical URI; caller must keep tracker credentials private.
    pub fn canonical(&self) -> String {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query.append_pair("xt", &format!("urn:btih:{}", self.hash));
        if let Some(name) = &self.name {
            query.append_pair("dn", name);
        }
        if let Some(length) = self.exact_length {
            query.append_pair("xl", &length.to_string());
        }
        for tracker in &self.trackers {
            query.append_pair("tr", tracker);
        }
        // Only the fixed URN separators become literal. Hash and optional values
        // stay escaped even when a caller manually constructs the public fields.
        let query = query
            .finish()
            .replacen("xt=urn%3Abtih%3A", "xt=urn:btih:", 1);
        format!("magnet:?{query}")
    }
}
fn normalize_hash(raw: &str) -> Result<String> {
    if raw.len() == 40 && raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Ok(raw.to_ascii_lowercase());
    }
    if raw.len() != 32 {
        return Err(Error::Invalid("invalid BTIH length".into()));
    }
    let mut accumulator = 0u32;
    let mut bits = 0;
    let mut result = String::with_capacity(40);
    let hex = b"0123456789abcdef";
    for b in raw.bytes() {
        let value = match b.to_ascii_uppercase() {
            b'A'..=b'Z' => b.to_ascii_uppercase() - b'A',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return Err(Error::Invalid("invalid base32 BTIH".into())),
        };
        accumulator = (accumulator << 5) | u32::from(value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            let byte = ((accumulator >> bits) & 255) as u8;
            result.push(hex[usize::from(byte >> 4)] as char);
            result.push(hex[usize::from(byte & 15)] as char);
        }
    }
    Ok(result)
}
/// Cross-platform path validation. Paths never become filesystem paths in RAM storage.
pub fn safe_path(path: &str) -> bool {
    !path.is_empty()
        && !path.contains(['\0', ':'])
        && !path.starts_with(['/', '\\'])
        && path
            .split(['/', '\\'])
            .all(|p| !p.is_empty() && p != "." && p != "..")
}
/// Resource and discovery configuration. Discovery is disabled by default.
pub struct Config {
    /// Shared logical RAM budget for all admitted torrents.
    pub memory_bytes: u64,
    /// Concurrent sessions including metadata resolution.
    pub sessions: usize,
    /// Maximum files per torrent.
    pub files: usize,
    /// Maximum piece length.
    pub piece_bytes: u32,
    /// Maximum supplied/resolved metadata bytes (post-resolution).
    pub metadata_bytes: usize,
    /// Default deadline for startup, resolution, and reader opening when stage-specific
    /// timeouts are not explicitly overridden.
    pub timeout: Duration,
    /// Optional dedicated deadline for DHT session bootstrap. Defaults to [`Self::timeout`].
    pub bootstrap_timeout: Option<Duration>,
    /// Optional dedicated deadline for metadata resolution. Defaults to [`Self::timeout`].
    pub metadata_timeout: Option<Duration>,
    /// Optional dedicated deadline for progressive reader startup. Defaults to [`Self::timeout`].
    pub read_timeout: Option<Duration>,
    /// Per-session peer limit.
    pub peers: usize,
    /// Explicit public-discovery consent. Do not enable for private magnets.
    pub public_discovery: bool,
    /// Additional DHT bootstrap contacts (host:port or numeric) combined with the
    /// four standard public routers when `public_discovery` is enabled.
    pub additional_dht_contacts: Vec<dht::DhtContact>,
    /// Enable uploads/seeding for the session lifetime.
    pub seed: bool,
    /// Optional download bytes/sec. None means unlimited.
    pub download_bps: Option<std::num::NonZeroU32>,
    /// Optional upload bytes/sec. None means unlimited.
    pub upload_bps: Option<std::num::NonZeroU32>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            memory_bytes: 64 * 1024 * 1024,
            sessions: 2,
            files: 256,
            piece_bytes: 4 * 1024 * 1024,
            metadata_bytes: 1024 * 1024,
            timeout: Duration::from_secs(30),
            bootstrap_timeout: None,
            metadata_timeout: None,
            read_timeout: None,
            peers: 32,
            public_discovery: false,
            additional_dht_contacts: Vec::new(),
            seed: false,
            download_bps: None,
            upload_bps: None,
        }
    }
}

/// Per-torrent discovery options separating BitTorrent payload peers and
/// additional trackers from DHT bootstrap contacts.
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    /// Explicit initial BitTorrent payload peers (`ip:port`), validated against
    /// the engine's destination policy before TCP/uTP I/O.
    pub initial_peers: Vec<SocketAddr>,
    /// Additional tracker URLs (`http://`, `https://`, `udp://`) merged with any
    /// trackers present in the magnet URI when public discovery is enabled.
    pub trackers: Vec<String>,
    /// Optional per-torrent override for the metadata resolution deadline.
    pub metadata_timeout: Option<Duration>,
}

impl OpenOptions {
    /// Create empty options with no extra peers or trackers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set explicit initial BitTorrent payload peers.
    pub fn with_initial_peers(mut self, peers: Vec<SocketAddr>) -> Self {
        self.initial_peers = peers;
        self
    }

    /// Set additional tracker URLs (`http://`, `https://`, `udp://`).
    pub fn with_trackers(mut self, trackers: Vec<String>) -> Self {
        self.trackers = trackers;
        self
    }

    /// Override the metadata resolution timeout for this torrent.
    pub fn with_metadata_timeout(mut self, timeout: Duration) -> Self {
        self.metadata_timeout = Some(timeout);
        self
    }
}
/// Configuration for bounded progressive torrent readers.
#[derive(Clone, Copy, Debug)]
pub struct ProgressiveConfig {
    /// Maximum read-ahead window in bytes per reader.
    pub read_ahead_bytes: u64,
    /// Maximum simultaneously admitted download pieces per torrent.
    pub max_inflight_pieces: std::num::NonZeroUsize,
}

impl Default for ProgressiveConfig {
    fn default() -> Self {
        Self {
            read_ahead_bytes: 4 * 1024 * 1024,
            max_inflight_pieces: std::num::NonZeroUsize::new(4).expect("positive constant"),
        }
    }
}

/// Instantaneous logical ownership observations shared by one engine.
/// Fields are loaded independently and are not a transactionally consistent view.
/// No field represents process RSS, disk use, peers or backend task counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EngineResources {
    /// Configured concurrent session admission permits.
    pub session_limit: usize,
    /// Held permits, including metadata startup, returned torrents and explicit
    /// shutdown until it returns. Dropping a torrent releases its permit; this
    /// does not establish that every backend task has exited.
    pub admitted_sessions: usize,
    /// Shared configured logical storage reservation limit.
    pub logical_payload_limit_bytes: u64,
    /// Shared reserved storage bytes including accounted allocation overhead,
    /// not just verified/retained payload pieces.
    /// Readers may retain storage after the torrent owner is dropped.
    pub logical_payload_reserved_bytes: u64,
    /// Live reader wrappers successfully returned by public `open_reader` calls,
    /// including readers opened by the Range bridge. Backend internal readers
    /// and pending reader creation are excluded.
    pub active_readers: usize,
    /// Cumulative bytes successfully read through those wrappers, including
    /// repeated reads after seek. Saturates at `u64::MAX`; never resets on drop.
    /// This measures delivery to callers, not network download or remote playback.
    pub delivered_bytes: u64,
}

struct SharedSession {
    session: Arc<Session>,
    cancel: CancellationToken,
    bootstrap_plan: dht::BootstrapPlan,
    bootstrap_ms: u64,
}

/// A bounded session factory with shared logical storage, optional warm public
/// DHT session reuse, and reader counters.
pub struct Engine {
    config: Config,
    network_policy: Arc<policy::NetworkPolicy>,
    reader_counters: Arc<read_metrics::Counters>,
    budget: Budget,
    slots: Arc<Semaphore>,
    progressive: Option<ProgressiveConfig>,
    dht_contacts: Option<Arc<dht::Contacts>>,
    shared_session: Arc<AsyncMutex<Option<SharedSession>>>,
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Ok(guard) = self.shared_session.try_lock()
            && let Some(shared) = guard.as_ref()
        {
            shared.cancel.cancel();
        }
    }
}
/// Selected-file description established from real torrent metadata.
#[derive(Clone, Debug)]
pub struct File {
    /// File index for open_reader.
    pub index: usize,
    /// Untrusted relative display path, validated for traversal.
    pub path: PathBuf,
    /// Exact file byte length.
    pub length: u64,
    /// Absolute offset within the torrent payload.
    pub offset: u64,
}
/// Coarse backend lifecycle state of a live torrent session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SwarmState {
    /// Resolving metadata or initializing storage.
    Initializing,
    /// Active peer swarm session.
    Live,
    /// Session is paused.
    Paused,
    /// Backend reported a fatal or transient error.
    Error,
}

/// Live swarm and storage telemetry snapshot for a running torrent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TorrentTelemetry {
    /// Connected live peer count.
    pub live_peers: u32,
    /// Current download rate in bytes per second.
    pub download_bytes_per_second: u64,
    /// Total bytes fetched from peers (including unchecked).
    pub fetched_bytes: u64,
    /// Verified bytes downloaded and hash-checked.
    pub checked_bytes: u64,
    /// Verified bytes currently retained for the requested file (or torrent).
    pub retained_bytes: u64,
    /// Current backend lifecycle state.
    pub state: Option<SwarmState>,
}

/// Real-time peer discovery and stage-timing observability for a torrent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiscoveryMetrics {
    /// Live DHT routing table and bootstrap contact observability.
    pub dht: dht::DhtDiscoverySnapshot,
    /// Distinct peers seen across DHT, trackers, PEX, and explicit peers.
    pub peers_seen: u32,
    /// Peers currently queued for connection attempts.
    pub peers_queued: u32,
    /// Peers currently performing TCP/uTP or BitTorrent handshakes.
    pub peers_connecting: u32,
    /// Connected live peers exchanging messages/pieces.
    pub peers_live: u32,
    /// Peers marked dead or disconnected after failures.
    pub peers_dead: u32,
    /// Elapsed milliseconds spent bootstrapping the DHT session.
    pub bootstrap_ms: u64,
    /// Elapsed milliseconds spent resolving torrent metadata.
    pub metadata_ms: u64,
    /// Number of tracker URLs supplied to this torrent (magnet + additional).
    pub tracker_count: usize,
    /// Number of explicit initial peers supplied to this torrent.
    pub explicit_peer_count: usize,
}

/// Owns one torrent lifecycle (backed either by the engine's shared warm public
/// session or an isolated private session). Explicit shutdown stops peers and
/// releases storage. Drop requests cancellation; call shutdown to await cleanup.
pub struct Torrent {
    session: Arc<Session>,
    torrent_id: usize,
    shared_session: bool,
    reader_counters: Arc<read_metrics::Counters>,
    handle: Arc<ManagedTorrent>,
    cancel: CancellationToken,
    name: Option<String>,
    files: Vec<File>,
    state: Arc<Mutex<Option<Arc<storage::Data>>>>,
    progressive_state: Arc<Mutex<Option<Arc<storage_adapter::Data>>>>,
    progressive: Option<ProgressiveConfig>,
    dht_contacts: Option<Arc<dht::Contacts>>,
    bootstrap_plan: dht::BootstrapPlan,
    bootstrap_ms: u64,
    metadata_ms: u64,
    tracker_count: usize,
    explicit_peer_count: usize,
    _slot: OwnedSemaphorePermit,
    read_timeout: Duration,
}

fn upstream<T>(r: anyhow::Result<T>) -> Result<T> {
    r.map_err(|err| {
        let msg = err.to_string();
        let lower = msg.to_ascii_lowercase();
        if lower.contains("timed out") || lower.contains("timeout") {
            Error::Timeout
        } else if lower.contains("cancelled") || lower.contains("canceled") {
            Error::Cancelled
        } else if lower.contains("denied") || lower.contains("policy") {
            Error::Invalid("destination denied by network policy".into())
        } else {
            Error::Provider("torrent operation failed".into())
        }
    })
}

fn validate_trackers(trackers: &[String]) -> Result<Vec<String>> {
    let mut validated = Vec::new();
    let mut seen = HashSet::new();
    for raw in trackers {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if validated.len() >= 32 {
            return Err(Error::Exhausted("tracker count"));
        }
        let parsed =
            url::Url::parse(trimmed).map_err(|_| Error::Invalid("invalid tracker URL".into()))?;
        if !matches!(parsed.scheme(), "http" | "https" | "udp") {
            return Err(Error::Invalid("unsupported tracker protocol".into()));
        }
        if seen.insert(trimmed.to_owned()) {
            validated.push(trimmed.to_owned());
        }
    }
    Ok(validated)
}
impl Engine {
    /// Create shared admission policies. No network or filesystem I/O occurs.
    pub fn new(config: Config) -> Result<Self> {
        if config.sessions == 0
            || config.sessions > Semaphore::MAX_PERMITS
            || config.files == 0
            || config.peers == 0
            || config.piece_bytes == 0
            || config.metadata_bytes == 0
            || config.timeout.is_zero()
            || config.bootstrap_timeout.is_some_and(|d| d.is_zero())
            || config.metadata_timeout.is_some_and(|d| d.is_zero())
            || config.read_timeout.is_some_and(|d| d.is_zero())
            || config.additional_dht_contacts.len() > dht::MAX_ADDITIONAL_CONTACTS
        {
            return Err(Error::Invalid("torrent limits must be positive".into()));
        }
        Ok(Self {
            network_policy: Arc::new(policy::NetworkPolicy::default()),
            reader_counters: Arc::new(read_metrics::Counters::default()),
            budget: Budget::new("torrent RAM", config.memory_bytes),
            slots: Arc::new(Semaphore::new(config.sessions)),
            config,
            progressive: None,
            dht_contacts: None,
            shared_session: Arc::new(AsyncMutex::new(None)),
        })
    }
    /// Configure a finite destination policy before starting sessions.
    /// Defaults to public unicast only. Local fixtures must explicitly pin each
    /// numeric endpoint, port and transport; policy is shared by all I/O paths.
    pub fn with_destination_policy(mut self, policy: Arc<policy::NetworkPolicy>) -> Result<Self> {
        if self.slots.available_permits() != self.config.sessions {
            return Err(Error::Invalid(
                "cannot replace policy with active sessions".into(),
            ));
        }
        self.network_policy = policy;
        Ok(self)
    }
    /// Attach optional bootstrap-contact persistence. Public discovery must already
    /// be explicitly enabled. Private metadata is rejected before session startup.
    /// This is not restoration of routing buckets or a transport egress policy.
    pub fn with_dht_contacts(mut self, contacts: Arc<dht::Contacts>) -> Result<Self> {
        if !self.config.public_discovery {
            return Err(Error::Invalid(
                "DHT contact persistence requires explicit public discovery".into(),
            ));
        }
        self.dht_contacts = Some(contacts);
        Ok(self)
    }
    /// Create an engine that downloads only requested torrent pieces.
    ///
    /// Progressive mode is consumer-only and does not support seeding.
    /// The logical payload budget is shared across sessions.
    /// Verified pieces outside active reader windows may be evicted
    /// and downloaded again when requested.
    pub fn new_progressive(config: Config, progressive: ProgressiveConfig) -> Result<Self> {
        if config.seed {
            return Err(Error::Invalid(
                "progressive storage does not support seeding".into(),
            ));
        }

        if progressive.read_ahead_bytes == 0
            || progressive.read_ahead_bytes > config.memory_bytes
            || config.memory_bytes < u64::from(config.piece_bytes)
        {
            return Err(Error::Invalid("invalid progressive storage limits".into()));
        }

        let mut engine = Self::new(config)?;
        engine.progressive = Some(progressive);

        Ok(engine)
    }

    /// Read bounded logical resource counters without starting any work.
    pub fn resources(&self) -> EngineResources {
        use std::sync::atomic::Ordering;
        EngineResources {
            session_limit: self.config.sessions,
            admitted_sessions: self
                .config
                .sessions
                .saturating_sub(self.slots.available_permits()),
            logical_payload_limit_bytes: self.budget.limit(),
            logical_payload_reserved_bytes: self.budget.used(),
            active_readers: self.reader_counters.readers.load(Ordering::Relaxed),
            delivered_bytes: self.reader_counters.delivered.load(Ordering::Relaxed),
        }
    }

    /// Logical reserved storage bytes, including payload reservations.
    /// This value does not represent total process RSS.
    pub fn reserved_bytes(&self) -> u64 {
        self.budget.used()
    }
    /// Open bounded .torrent bytes with optional explicit initial peers. Trackers,
    /// DHT and local multicast remain disabled unless public discovery is enabled.
    pub async fn open_bytes(
        &self,
        bytes: Vec<u8>,
        peers: Vec<SocketAddr>,
        cancel: &CancellationToken,
    ) -> Result<Torrent> {
        self.open_bytes_with_options(bytes, OpenOptions::new().with_initial_peers(peers), cancel)
            .await
    }

    /// Open bounded .torrent bytes with typed discovery options (explicit peers,
    /// additional trackers, and optional metadata timeout override).
    pub async fn open_bytes_with_options(
        &self,
        bytes: Vec<u8>,
        options: OpenOptions,
        cancel: &CancellationToken,
    ) -> Result<Torrent> {
        if bytes.len() > self.config.metadata_bytes {
            return Err(Error::Exhausted("torrent metadata"));
        }
        if self.config.public_discovery {
            let metadata = librqbit_core::torrent_metainfo::torrent_from_bytes(&bytes)
                .map_err(|_| Error::Invalid("invalid torrent metadata".into()))?;
            if metadata.info.data.private {
                return Err(Error::Invalid(
                    "private torrent cannot use public discovery".into(),
                ));
            }
        }
        self.open(AddTorrent::from_bytes(bytes), 0, options, cancel)
            .await
    }

    /// Resolve and open a magnet. Upstream 9.1 bounds each peer metadata buffer
    /// to 32 MiB; this API's smaller metadata limit is checked after resolution.
    /// Public discovery must only be enabled for a known public torrent. Private
    /// magnets must use explicit peers with public discovery disabled.
    pub async fn open_magnet(
        &self,
        raw: &str,
        peers: Vec<SocketAddr>,
        cancel: &CancellationToken,
    ) -> Result<Torrent> {
        self.open_magnet_with_options(raw, OpenOptions::new().with_initial_peers(peers), cancel)
            .await
    }

    /// Resolve and open a magnet with typed discovery options (explicit initial
    /// peers, additional trackers merged with magnet trackers, and optional
    /// metadata timeout override).
    pub async fn open_magnet_with_options(
        &self,
        raw: &str,
        mut options: OpenOptions,
        cancel: &CancellationToken,
    ) -> Result<Torrent> {
        let mut magnet = Magnet::parse(raw)?;
        if !self.config.public_discovery && !options.trackers.is_empty() {
            return Err(Error::Invalid(
                "additional trackers require explicit public discovery".into(),
            ));
        }
        let extra_trackers = validate_trackers(&options.trackers)?;
        for tracker in extra_trackers {
            if !magnet.trackers.contains(&tracker) {
                if magnet.trackers.len() >= 32 {
                    return Err(Error::Exhausted("tracker count"));
                }
                magnet.trackers.push(tracker);
            }
        }
        let magnet_tracker_count = magnet.trackers.len();
        options.trackers.clear();
        let canonical = magnet.canonical();
        self.open(
            AddTorrent::from_url(&canonical),
            magnet_tracker_count,
            options,
            cancel,
        )
        .await
    }

    /// Read live DHT discovery observability from the engine's warm shared public
    /// session, if initialized.
    pub async fn dht_metrics(&self) -> dht::DhtDiscoverySnapshot {
        let guard = self.shared_session.lock().await;
        let Some(shared) = guard.as_ref() else {
            return dht::DhtDiscoverySnapshot::default();
        };
        let (policy, max_nodes) = match &self.dht_contacts {
            Some(contacts) => (contacts.policy().clone(), contacts.max_nodes()),
            None => (dht::NodePolicy::PublicUnicast, 512),
        };
        dht::inspect_session_dht(&shared.session, &policy, max_nodes, &shared.bootstrap_plan)
    }

    /// Explicitly checkpoint responsive DHT contacts from the shared public session.
    pub async fn checkpoint_dht(&self, cancel: &CancellationToken) -> Result<dht::Checkpoint> {
        let contacts = self.dht_contacts.as_ref().ok_or(Error::Unsupported(
            "DHT contact persistence is not configured",
        ))?;
        let session = {
            let guard = self.shared_session.lock().await;
            guard
                .as_ref()
                .map(|shared| Arc::clone(&shared.session))
                .ok_or(Error::Unsupported("DHT session is not initialized"))?
        };
        contacts.checkpoint(&session, cancel).await
    }

    /// Stop the shared public DHT session (if initialized) and persist a final
    /// checkpoint when DHT contact persistence is configured.
    pub async fn shutdown(&self, cancel: &CancellationToken) -> Result<()> {
        let shared = self.shared_session.lock().await.take();
        let Some(shared) = shared else {
            return Ok(());
        };
        let checkpoint_result = if let Some(contacts) = &self.dht_contacts {
            Some(contacts.checkpoint(&shared.session, cancel).await)
        } else {
            None
        };
        shared.cancel.cancel();
        shared.session.stop().await;
        if let Some(result) = checkpoint_result {
            result.map(|_| ())
        } else {
            Ok(())
        }
    }

    async fn build_public_session(
        &self,
        plan: &dht::BootstrapPlan,
        session_cancel: &CancellationToken,
        timeout: Duration,
    ) -> Result<(Arc<Session>, u64)> {
        let started = Instant::now();
        let session = crate::core::bounded(session_cancel, timeout, async {
            upstream(
                Session::new_with_opts(
                    std::env::temp_dir(),
                    SessionOptions {
                        network_policy: Some(self.network_policy.clone()),
                        dht: Some(DhtSessionConfig {
                            bootstrap_addrs: Some(plan.addrs.clone()),
                            port: None,
                            persistence: None,
                        }),
                        disable_trackers: false,
                        disable_local_service_discovery: true,
                        persistence: None,
                        cancellation_token: Some(session_cancel.clone()),
                        peer_limit: Some(self.config.peers),
                        concurrent_init_limit: Some(self.config.sessions.max(1)),
                        disable_upload: !self.config.seed,
                        ratelimits: librqbit::limits::LimitsConfig {
                            download_bps: self.config.download_bps,
                            upload_bps: self.config.upload_bps,
                        },
                        ..Default::default()
                    },
                )
                .await,
            )
        })
        .await?;
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok((session, elapsed_ms))
    }

    async fn ensure_public_session(
        &self,
        cancel: &CancellationToken,
    ) -> Result<(Arc<Session>, dht::BootstrapPlan, u64)> {
        let mut guard = self.shared_session.lock().await;
        if let Some(shared) = guard.as_ref()
            && !shared.cancel.is_cancelled()
        {
            return Ok((
                Arc::clone(&shared.session),
                shared.bootstrap_plan.clone(),
                shared.bootstrap_ms,
            ));
        }

        let bootstrap_timeout = self.config.bootstrap_timeout.unwrap_or(self.config.timeout);
        let plan = match &self.dht_contacts {
            Some(contacts) => {
                contacts
                    .resolve_bootstrap(true, &self.config.additional_dht_contacts, cancel)
                    .await?
            }
            None => dht::public_bootstrap_plan(&self.config.additional_dht_contacts),
        };

        let session_cancel = CancellationToken::new();
        let build_result = self
            .build_public_session(&plan, &session_cancel, bootstrap_timeout)
            .await;

        let (session, effective_plan, bootstrap_ms) = match build_result {
            Ok((session, elapsed)) => (session, plan, elapsed),
            Err(first_err)
                if !cancel.is_cancelled()
                    && plan.configured_routers > 0
                    && (plan.restored_contacts > 0 || plan.additional_contacts > 0) =>
            {
                // Bounded automatic recovery: retry with the 4 standard public routers
                // alone so dead/unresponsive persisted contacts never break discovery.
                session_cancel.cancel();
                tokio::time::sleep(Duration::from_millis(200)).await;
                if cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let fallback_plan = dht::public_bootstrap_plan(&[]);
                let retry_cancel = CancellationToken::new();
                match self
                    .build_public_session(&fallback_plan, &retry_cancel, bootstrap_timeout)
                    .await
                {
                    Ok((session, elapsed)) => {
                        *guard = Some(SharedSession {
                            session: Arc::clone(&session),
                            cancel: retry_cancel,
                            bootstrap_plan: fallback_plan.clone(),
                            bootstrap_ms: elapsed,
                        });
                        return Ok((session, fallback_plan, elapsed));
                    }
                    Err(_) => return Err(first_err),
                }
            }
            Err(err) => {
                session_cancel.cancel();
                return Err(err);
            }
        };

        *guard = Some(SharedSession {
            session: Arc::clone(&session),
            cancel: session_cancel,
            bootstrap_plan: effective_plan.clone(),
            bootstrap_ms,
        });
        Ok((session, effective_plan, bootstrap_ms))
    }

    async fn open(
        &self,
        input: AddTorrent<'_>,
        magnet_tracker_count: usize,
        options: OpenOptions,
        parent: &CancellationToken,
    ) -> Result<Torrent> {
        let OpenOptions {
            initial_peers,
            trackers,
            metadata_timeout: override_metadata_timeout,
        } = options;

        if initial_peers.len() > self.config.peers {
            return Err(Error::Exhausted("initial peers"));
        }
        if !self.config.public_discovery && !trackers.is_empty() {
            return Err(Error::Invalid(
                "additional trackers require explicit public discovery".into(),
            ));
        }
        let validated_trackers = validate_trackers(&trackers)?;
        let total_tracker_count = magnet_tracker_count + validated_trackers.len();
        if total_tracker_count > 32 {
            return Err(Error::Exhausted("tracker count"));
        }
        for peer in &initial_peers {
            self.network_policy
                .authorize(*peer, policy::Traffic::PeerTcp)
                .map_err(|_| Error::Invalid("initial peer denied by destination policy".into()))?;
        }
        let explicit_peer_count = initial_peers.len();

        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Exhausted("torrent sessions"))?;
        let cancel = parent.child_token();
        let state = Arc::new(Mutex::new(None));
        let progressive_state = Arc::new(Mutex::new(None));

        let factory = if self.progressive.is_some() {
            upstream(storage_adapter::ProgressiveStorageFactory::new(
                self.budget.clone(),
                self.config.files,
                u64::from(self.config.piece_bytes),
            ))?
            .with_state(progressive_state.clone())
            .boxed()
        } else {
            storage::MemoryFactory {
                budget: self.budget.clone(),
                max_files: self.config.files,
                max_piece: self.config.piece_bytes,
                state: state.clone(),
            }
            .boxed()
        };

        let (session, shared_session, bootstrap_plan, bootstrap_ms) =
            if self.config.public_discovery {
                let (session, plan, elapsed) = self.ensure_public_session(&cancel).await?;
                (session, true, plan, elapsed)
            } else {
                let bootstrap_timeout =
                    self.config.bootstrap_timeout.unwrap_or(self.config.timeout);
                let started = Instant::now();
                let session = crate::core::bounded(&cancel, bootstrap_timeout, async {
                    upstream(
                        Session::new_with_opts(
                            std::env::temp_dir(),
                            SessionOptions {
                                network_policy: Some(self.network_policy.clone()),
                                dht: None,
                                disable_trackers: true,
                                disable_local_service_discovery: true,
                                persistence: None,
                                cancellation_token: Some(cancel.clone()),
                                peer_limit: Some(self.config.peers),
                                concurrent_init_limit: Some(1),
                                disable_upload: !self.config.seed,
                                ratelimits: librqbit::limits::LimitsConfig {
                                    download_bps: self.config.download_bps,
                                    upload_bps: self.config.upload_bps,
                                },
                                ..Default::default()
                            },
                        )
                        .await,
                    )
                })
                .await?;
                let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                (session, false, dht::BootstrapPlan::default(), elapsed)
            };

        let metadata_timeout = override_metadata_timeout
            .or(self.config.metadata_timeout)
            .unwrap_or(self.config.timeout);
        let read_timeout = self.config.read_timeout.unwrap_or(self.config.timeout);
        let metadata_started = Instant::now();

        let added_id = Arc::new(Mutex::new(None::<usize>));
        let added_id_capture = Arc::clone(&added_id);
        let result = crate::core::bounded(&cancel, metadata_timeout, async {
            let response = upstream(
                session
                    .add_torrent(
                        input,
                        Some(AddTorrentOptions {
                            initial_peers: (!initial_peers.is_empty()).then_some(initial_peers),
                            trackers: (!validated_trackers.is_empty())
                                .then_some(validated_trackers),
                            storage_factory: Some(factory),
                            progressive_max_inflight_pieces: self
                                .progressive
                                .map(|config| config.max_inflight_pieces),
                            peer_limit: Some(self.config.peers),
                            ..Default::default()
                        }),
                    )
                    .await,
            )?;
            let (torrent_id, handle) = match response {
                AddTorrentResponse::Added(id, handle)
                | AddTorrentResponse::AlreadyManaged(id, handle) => (id, handle),
                AddTorrentResponse::ListOnly(_) => return Err(Error::Task),
            };
            if let Ok(mut guard) = added_id_capture.lock() {
                *guard = Some(torrent_id);
            }
            upstream(handle.wait_until_initialized().await)?;
            let (name, files) = upstream(handle.with_metadata(
                |meta| -> Result<(Option<String>, Vec<File>)> {
                    if meta.torrent_bytes.len() > self.config.metadata_bytes {
                        return Err(Error::Exhausted("torrent metadata"));
                    }
                    if self.config.public_discovery && meta.info.info().private {
                        return Err(Error::Invalid(
                            "private torrent cannot use public discovery".into(),
                        ));
                    }
                    let display_name = meta
                        .info
                        .name()
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    let files = meta
                        .file_infos
                        .iter()
                        .enumerate()
                        .map(|(index, f)| {
                            if !safe_path(&f.relative_filename.to_string_lossy()) {
                                return Err(Error::Invalid("unsafe torrent path".into()));
                            }
                            Ok(File {
                                index,
                                path: f.relative_filename.clone(),
                                length: f.len,
                                offset: f.offset_in_torrent,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Ok((display_name, files))
                },
            ))??;
            Ok((torrent_id, handle, name, files))
        })
        .await;

        let metadata_ms = u64::try_from(metadata_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match result {
            Ok((torrent_id, handle, name, files)) => Ok(Torrent {
                session,
                torrent_id,
                shared_session,
                reader_counters: self.reader_counters.clone(),
                handle,
                cancel,
                name,
                files,
                state,
                progressive_state,
                progressive: self.progressive,
                dht_contacts: self.dht_contacts.clone(),
                bootstrap_plan,
                bootstrap_ms,
                metadata_ms,
                tracker_count: total_tracker_count,
                explicit_peer_count,
                _slot: slot,
                read_timeout,
            }),
            Err(error) => {
                cancel.cancel();
                if shared_session {
                    let cleanup_id = added_id.lock().ok().and_then(|guard| *guard);
                    if let Some(id) = cleanup_id
                        && let Err(del_err) = session.delete(TorrentIdOrHash::Id(id), false).await
                    {
                        let _ = del_err;
                    }
                    // Persist any responsive DHT contacts discovered before metadata failure
                    // using a fresh bounded token so cancelled opens still save good nodes.
                    if let Some(contacts) = &self.dht_contacts {
                        let save_cancel = CancellationToken::new();
                        if let Err(save_err) = contacts.checkpoint(&session, &save_cancel).await {
                            let _ = save_err;
                        }
                    }
                } else {
                    session.stop().await;
                }
                Err(error)
            }
        }
    }
}
impl Torrent {
    /// Metadata-derived display name when present and non-empty.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
    /// Metadata-derived file list, independent of media extensions.
    pub fn files(&self) -> &[File] {
        &self.files
    }
    /// Snapshot of live swarm and storage telemetry for the given file index.
    pub fn telemetry(&self, file_index: usize) -> TorrentTelemetry {
        let stats = self.handle.stats();
        let file_retained = if self.progressive.is_some() {
            self.retained_bytes()
        } else {
            stats
                .file_progress
                .get(file_index)
                .copied()
                .unwrap_or(stats.progress_bytes)
        };
        let (live_peers, download_bytes_per_second, fetched_bytes, checked_bytes) =
            match stats.live.as_ref() {
                Some(live) => (
                    live.snapshot.peer_stats.live,
                    live.download_speed.as_bytes(),
                    live.snapshot.fetched_bytes,
                    live.snapshot.downloaded_and_checked_bytes,
                ),
                None => (0, 0, stats.progress_bytes, stats.progress_bytes),
            };
        let state = Some(match stats.state {
            librqbit::TorrentStatsState::Initializing { .. } => SwarmState::Initializing,
            librqbit::TorrentStatsState::Live => SwarmState::Live,
            librqbit::TorrentStatsState::Paused => SwarmState::Paused,
            librqbit::TorrentStatsState::Error => SwarmState::Error,
        });
        TorrentTelemetry {
            live_peers,
            download_bytes_per_second,
            fetched_bytes,
            checked_bytes,
            retained_bytes: file_retained,
            state,
        }
    }
    /// Real-time peer discovery, DHT health, and stage-timing observability.
    pub fn discovery_metrics(&self) -> DiscoveryMetrics {
        let (policy, max_nodes) = match &self.dht_contacts {
            Some(contacts) => (contacts.policy().clone(), contacts.max_nodes()),
            None => (dht::NodePolicy::PublicUnicast, 512),
        };
        let dht = dht::inspect_session_dht(&self.session, &policy, max_nodes, &self.bootstrap_plan);
        let stats = self.handle.stats();
        let (peers_seen, peers_queued, peers_connecting, peers_live, peers_dead) =
            match stats.live.as_ref() {
                Some(live) => {
                    let ps = &live.snapshot.peer_stats;
                    (ps.seen, ps.queued, ps.connecting, ps.live, ps.dead)
                }
                None => (0, 0, 0, 0, 0),
            };
        DiscoveryMetrics {
            dht,
            peers_seen,
            peers_queued,
            peers_connecting,
            peers_live,
            peers_dead,
            bootstrap_ms: self.bootstrap_ms,
            metadata_ms: self.metadata_ms,
            tracker_count: self.tracker_count,
            explicit_peer_count: self.explicit_peer_count,
        }
    }

    /// Open an independent seekable reader. librqbit prioritizes its active read
    /// window. Cancellation controls startup; reads observe session cancellation.
    pub async fn open_reader(&self, index: usize) -> Result<Reader> {
        if index >= self.files.len() {
            return Err(Error::Invalid("invalid file index".into()));
        }
        let stream = crate::core::bounded(&self.cancel, self.read_timeout, async {
            match self.progressive {
                Some(config) => upstream(
                    self.handle
                        .clone()
                        .stream_with_read_ahead(index, config.read_ahead_bytes)
                        .await,
                ),
                None => upstream(self.handle.clone().stream(index).await),
            }
        })
        .await?;
        Ok(Reader::Seekable(Box::new(read_metrics::Metered::new(
            stream,
            self.reader_counters.clone(),
        )?)))
    }
    /// Contiguous verified bytes from a file-relative playback position, distinct
    /// from total downloaded bytes. Unknown/initializing state returns zero.
    pub fn playable_bytes(&self, index: usize, position: u64) -> Result<u64> {
        let file = self
            .files
            .get(index)
            .ok_or_else(|| Error::Invalid("invalid file index".into()))?;
        if position > file.length {
            return Err(Error::Invalid("position exceeds file length".into()));
        }
        if self.progressive.is_some() {
            let state = self.progressive_state.lock().map_err(|_| Error::Task)?;

            return match state.as_ref() {
                Some(data) => {
                    upstream(data.contiguous(file.offset + position, file.offset + file.length))
                }
                None => Ok(0),
            };
        }

        let state = self.state.lock().map_err(|_| Error::Task)?;
        Ok(state.as_ref().map_or(0, |s| {
            s.contiguous(file.offset + position, file.offset + file.length)
        }))
    }
    /// Cumulative verified bytes downloaded during the live session.
    ///
    /// Includes repeated downloads of previously evicted pieces.
    /// Falls back to retained progress when no live state is available.
    pub fn downloaded_bytes(&self) -> u64 {
        if self.progressive.is_some() {
            return self.handle.live().map_or_else(
                || self.handle.stats().progress_bytes,
                |live| live.get_downloaded_bytes(),
            );
        }

        self.handle.stats().progress_bytes
    }

    /// Verified payload currently retained by the torrent.
    ///
    /// In progressive mode this value can decrease after eviction.
    /// It excludes incomplete pieces and does not represent process RSS.
    pub fn retained_bytes(&self) -> u64 {
        self.handle.stats().progress_bytes
    }
    /// Explicitly checkpoint bootstrap contacts. No infohash, torrent peers or
    /// credentials enter this snapshot. Store/policy/cancellation errors propagate.
    pub async fn checkpoint_dht(&self, cancel: &CancellationToken) -> Result<dht::Checkpoint> {
        self.dht_contacts
            .as_ref()
            .ok_or(Error::Unsupported(
                "DHT contact persistence is not configured",
            ))?
            .checkpoint(&self.session, cancel)
            .await
    }
    /// Stop this torrent and save a final DHT contact checkpoint.
    ///
    /// For engines sharing a warm public DHT session, only this torrent is
    /// removed from the session so sibling and subsequent torrents retain warm
    /// DHT state. Storage/policy/cancellation errors propagate explicitly.
    pub async fn shutdown_preserving_dht(self, cancel: &CancellationToken) -> Result<()> {
        self.cancel.cancel();
        let checkpoint = self.checkpoint_dht(cancel).await;
        if self.shared_session {
            let _ = self
                .session
                .delete(TorrentIdOrHash::Id(self.torrent_id), false)
                .await;
        } else {
            self.session.stop().await;
        }
        if let Ok(mut guard) = self.state.lock() {
            *guard = None;
        }
        if let Ok(mut guard) = self.progressive_state.lock() {
            *guard = None;
        }
        checkpoint.map(|_| ())
    }

    /// Stop this torrent and release its storage once all readers/bridges drop.
    ///
    /// For engines sharing a warm public DHT session, removes only this torrent
    /// while keeping the shared DHT session alive until [`Engine::shutdown`].
    pub async fn shutdown(self) {
        self.cancel.cancel();
        if self.shared_session {
            let _ = self
                .session
                .delete(TorrentIdOrHash::Id(self.torrent_id), false)
                .await;
        } else {
            self.session.stop().await;
        }
        if let Ok(mut guard) = self.state.lock() {
            *guard = None;
        }
        if let Ok(mut guard) = self.progressive_state.lock() {
            *guard = None;
        }
    }
}
impl Drop for Torrent {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Deterministic loopback-only local seeder for consumer integration tests.
/// Disables DHT, trackers and local service discovery; binds an ephemeral
/// `127.0.0.1` listener and never touches the public network.
pub struct LocalSeed {
    session: Arc<Session>,
    address: SocketAddr,
    magnet: String,
    metadata: Vec<u8>,
}

impl LocalSeed {
    /// Create torrent metainfo for `path` and start a loopback-only seeder.
    pub async fn start(path: &std::path::Path, piece_length: Option<u32>) -> Result<Self> {
        let dir = path
            .parent()
            .ok_or_else(|| Error::Invalid("seed path must have a parent directory".into()))?;
        let created = upstream(
            librqbit::create_torrent(
                path,
                librqbit::CreateTorrentOptions {
                    piece_length,
                    ..Default::default()
                },
                &librqbit::spawn_utils::BlockingSpawner::new(1),
            )
            .await,
        )?;
        let metadata = upstream(created.as_bytes())?.to_vec();
        let magnet = format!("magnet:?xt=urn:btih:{}", created.info_hash().as_string());
        let session = upstream(
            Session::new_with_opts(
                dir.to_owned(),
                SessionOptions {
                    dht: None,
                    disable_trackers: true,
                    disable_local_service_discovery: true,
                    disable_upload: false,
                    listen: Some(librqbit::ListenerOptions {
                        listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                        ipv4_only: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await,
        )?;
        let address = session
            .listen_addr()
            .ok_or_else(|| Error::Provider("local seed listener unavailable".into()))?;
        let handle = upstream(
            session
                .add_torrent(
                    AddTorrent::from_bytes(metadata.clone()),
                    Some(AddTorrentOptions {
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await,
        )?
        .into_handle()
        .ok_or(Error::Task)?;
        upstream(handle.wait_until_initialized().await)?;
        Ok(Self {
            session,
            address,
            magnet,
            metadata,
        })
    }

    /// Ephemeral loopback TCP listen address of the local seeder.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Canonical magnet URI for the seeded metainfo.
    pub fn magnet(&self) -> &str {
        &self.magnet
    }

    /// Raw bencoded `.torrent` metainfo bytes.
    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    /// Stop the local seeder session and release its listener.
    pub async fn stop(self) {
        self.session.stop().await;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn magnets_validate_hex_base32_and_conflicts() {
        let a = Magnet::parse("magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        assert_eq!(a.hash, "0000000000000000000000000000000000000000");
        let b =
            Magnet::parse("magnet:?xt=urn:btih:0123456789ABCDEF0123456789ABCDEF01234567").unwrap();
        assert_eq!(Magnet::parse(&b.canonical()).unwrap().hash, b.hash);
        assert!(Magnet::parse("magnet:?xt=urn:btih:bad").is_err());
        assert!(Magnet::parse("https://example.com").is_err());
    }
    #[test]
    fn paths_are_portable() {
        for p in ["../x", "a/../x", "C:\\x", "/x", "\\x", "a//b", "a\0b"] {
            assert!(!safe_path(p));
        }
        assert!(safe_path("fixture/movie.webm"));
    }
}

mod piece_storage;

mod storage_adapter;
