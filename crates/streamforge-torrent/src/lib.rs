//! librqbit-backed torrent inputs with explicit ownership and logical RAM admission.
//! The memory backend reserves the whole torrent, not an evicting partial cache.
//! No media files are written to disk. Logical allocation accounting is not RSS.
pub mod http;
mod storage;
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
    storage::StorageFactoryExt,
};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use streamforge_core::{Budget, CancellationToken, Error, Reader, Result};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
/// Parsed v1 magnet. Deliberately omits Debug to avoid tracker credential logging.
pub struct Magnet {
    /// Canonical lowercase 40-character BTIH.
    pub hash: String,
    /// Optional display name.
    pub name: Option<String>,
    /// Tracker URLs, not automatically trusted.
    pub trackers: Vec<String>,
}
impl Magnet {
    /// Parse hex/base32 v1 magnets with bounded URI and tracker counts.
    /// Conflicting hashes, malformed hashes and unsupported trackers are rejected.
    pub fn parse(raw: &str) -> Result<Self> {
        if raw.len() > 8192 {
            return Err(Error::Exhausted("magnet bytes"));
        }
        let url = url::Url::parse(raw).map_err(|_| Error::Invalid("invalid magnet URI".into()))?;
        if url.scheme() != "magnet" {
            return Err(Error::Invalid("expected magnet URI".into()));
        }
        let mut hash = None;
        let mut name = None;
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
                "dn" => name = Some(value.into_owned()),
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
        for tracker in &self.trackers {
            query.append_pair("tr", tracker);
        }
        format!("magnet:?{}", query.finish())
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
    /// Deadline for resolution, startup, and reader opening.
    pub timeout: Duration,
    /// Per-session peer limit.
    pub peers: usize,
    /// Explicit public-discovery consent. Do not enable for private magnets.
    pub public_discovery: bool,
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
            peers: 32,
            public_discovery: false,
            seed: false,
            download_bps: None,
            upload_bps: None,
        }
    }
}
/// A bounded session factory; clones of a budget are shared across active torrents.
pub struct Engine {
    config: Config,
    budget: Budget,
    slots: Arc<Semaphore>,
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
/// Owns one librqbit session. Explicit shutdown stops peers and releases storage.
/// Drop requests cancellation; call shutdown to await cleanup.
pub struct Torrent {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    cancel: CancellationToken,
    files: Vec<File>,
    state: Arc<Mutex<Option<Arc<storage::Data>>>>,
    _slot: OwnedSemaphorePermit,
    timeout: Duration,
}
fn upstream<T>(r: anyhow::Result<T>) -> Result<T> {
    r.map_err(|_| Error::Provider("torrent operation failed".into()))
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
        {
            return Err(Error::Invalid("torrent limits must be positive".into()));
        }
        Ok(Self {
            budget: Budget::new("torrent RAM", config.memory_bytes),
            slots: Arc::new(Semaphore::new(config.sessions)),
            config,
        })
    }
    /// Logical reserved storage bytes, including conservative bookkeeping charges.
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
        if bytes.len() > self.config.metadata_bytes {
            return Err(Error::Exhausted("torrent metadata"));
        }
        self.open(AddTorrent::from_bytes(bytes), peers, cancel)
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
        let magnet = Magnet::parse(raw)?;
        let canonical = magnet.canonical();
        self.open(AddTorrent::from_url(&canonical), peers, cancel)
            .await
    }
    async fn open(
        &self,
        input: AddTorrent<'_>,
        peers: Vec<SocketAddr>,
        parent: &CancellationToken,
    ) -> Result<Torrent> {
        if peers.len() > self.config.peers {
            return Err(Error::Exhausted("initial peers"));
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Exhausted("torrent sessions"))?;
        let cancel = parent.child_token();
        let state = Arc::new(Mutex::new(None));
        let factory = storage::MemoryFactory {
            budget: self.budget.clone(),
            max_files: self.config.files,
            max_piece: self.config.piece_bytes,
            state: state.clone(),
        };
        let session = streamforge_core::bounded(&cancel, self.config.timeout, async {
            upstream(
                Session::new_with_opts(
                    std::env::temp_dir(),
                    SessionOptions {
                        dht: self.config.public_discovery.then_some(DhtSessionConfig {
                            bootstrap_addrs: None,
                            port: None,
                            persistence: None,
                        }),
                        disable_trackers: !self.config.public_discovery,
                        disable_local_service_discovery: true,
                        persistence: None,
                        default_storage_factory: Some(factory.boxed()),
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
        let result = streamforge_core::bounded(&cancel, self.config.timeout, async {
            let handle = upstream(
                session
                    .add_torrent(
                        input,
                        Some(AddTorrentOptions {
                            initial_peers: Some(peers),
                            peer_limit: Some(self.config.peers),
                            ..Default::default()
                        }),
                    )
                    .await,
            )?
            .into_handle()
            .ok_or(Error::Task)?;
            upstream(handle.wait_until_initialized().await)?;
            let files = upstream(handle.with_metadata(|meta| -> Result<Vec<File>> {
                if meta.torrent_bytes.len() > self.config.metadata_bytes {
                    return Err(Error::Exhausted("torrent metadata"));
                }
                meta.file_infos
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
                    .collect()
            }))??;
            Ok((handle, files))
        })
        .await;
        match result {
            Ok((handle, files)) => Ok(Torrent {
                session,
                handle,
                cancel,
                files,
                state,
                _slot: slot,
                timeout: self.config.timeout,
            }),
            Err(error) => {
                cancel.cancel();
                session.stop().await;
                Err(error)
            }
        }
    }
}
impl Torrent {
    /// Metadata-derived file list, independent of media extensions.
    pub fn files(&self) -> &[File] {
        &self.files
    }
    /// Open an independent seekable reader. librqbit prioritizes its active read
    /// window. Cancellation controls startup; reads observe session cancellation.
    pub async fn open_reader(&self, index: usize) -> Result<Reader> {
        if index >= self.files.len() {
            return Err(Error::Invalid("invalid file index".into()));
        }
        let stream = streamforge_core::bounded(&self.cancel, self.timeout, async {
            upstream(self.handle.clone().stream(index).await)
        })
        .await?;
        Ok(Reader::Seekable(Box::new(stream)))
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
        let state = self.state.lock().map_err(|_| Error::Task)?;
        Ok(state.as_ref().map_or(0, |s| {
            s.contiguous(file.offset + position, file.offset + file.length)
        }))
    }
    /// Total verified downloaded bytes reported by librqbit, not playable buffer.
    pub fn downloaded_bytes(&self) -> u64 {
        self.handle.stats().progress_bytes
    }
    /// Stop the owned session and release memory once all readers/bridges drop.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        self.session.stop().await;
    }
}
impl Drop for Torrent {
    fn drop(&mut self) {
        self.cancel.cancel();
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
