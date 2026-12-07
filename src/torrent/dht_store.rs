//! Optional, bounded persistence of DHT routing/bootstrap contacts only.
//!
//! No magnets, torrent identities, payload peers, or application credentials are
//! stored. The engine owns discovery consent and address policy. This is not a
//! complete DHT table/identity restore. File paths must be exclusively owned by
//! the caller in a trusted, stable directory. Recognized snapshots may be replaced;
//! other files, directories, symlinks, corrupt data and unknown versions are not.
//! Independent stores use atomic publication with last-writer-wins updates.
//! Protection against an actor concurrently mutating the owned path/parent is
//! outside this path-based contract. CRC detects corruption, not authentication.
use crate::core::{CancellationToken, Error, Result};
use std::{
    fs::{File, OpenOptions},
    future::Future,
    io::{Read, Write},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6},
    path::{Component, Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, Semaphore};

const MAGIC: &[u8; 8] = b"SFDHT\0\0\0";
const VERSION: u16 = 1;
const HEADER: usize = 24;
const HARD_BYTES: usize = 16 * 1024 * 1024;
const HARD_NODES: usize = 262_144;

/// Per-operation logical data limits, independent of process RSS.
#[derive(Clone, Copy)]
pub struct Limits {
    /// Maximum routing contacts, with an absolute ceiling of 262,144.
    pub max_nodes: usize,
    /// Maximum encoded snapshot size, at most 16 MiB.
    pub max_bytes: usize,
    /// Admission/I/O deadline. Cancellation is cooperative for filesystem calls:
    /// cleanup is joined and may outlast this deadline on a stalled filesystem.
    pub timeout: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_nodes: 2048,
            max_bytes: 64 * 1024,
            timeout: Duration::from_secs(2),
        }
    }
}
impl Limits {
    fn validate(self) -> Result<Self> {
        if self.max_nodes == 0
            || self.max_nodes > HARD_NODES
            || self.max_bytes < HEADER
            || self.max_bytes > HARD_BYTES
            || self.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(self.timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid DHT contact store limits".into()));
        }
        Ok(self)
    }
}
/// A bounded routing-contact snapshot; intentionally not Debug formatted.
#[derive(Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// Routing/bootstrap sockets, not torrent payload peers. Address admission and
    /// separation of public/private sessions belong to the engine, not this store.
    pub nodes: Vec<SocketAddr>,
}
/// Object-safe async store operation.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;
/// Optional contact persistence. Errors are explicit; missing state returns None.
pub trait Store: Send + Sync {
    /// Load owned state. Cancellation/timeouts never return a partial snapshot.
    fn load<'a>(&'a self, cancel: &'a CancellationToken) -> StoreFuture<'a, Option<Snapshot>>;
    /// Atomically replace recognized owned state. Commit can win a cancellation
    /// race; complete published state is never deleted as compensation.
    fn save<'a>(
        &'a self,
        snapshot: &'a Snapshot,
        cancel: &'a CancellationToken,
    ) -> StoreFuture<'a, ()>;
}
/// In-memory store with bounded data and serialized operations. Clones share state.
#[derive(Clone)]
pub struct MemoryStore {
    limits: Limits,
    state: Arc<Mutex<Option<Snapshot>>>,
}
impl MemoryStore {
    /// Validate limits and create empty state without I/O.
    pub fn new(limits: Limits) -> Result<Self> {
        Ok(Self {
            limits: limits.validate()?,
            state: Arc::new(Mutex::new(None)),
        })
    }
}
impl Store for MemoryStore {
    fn load<'a>(&'a self, cancel: &'a CancellationToken) -> StoreFuture<'a, Option<Snapshot>> {
        Box::pin(async move {
            crate::core::bounded(cancel, self.limits.timeout, async {
                let state = self.state.lock().await;
                check_cancel(cancel)?;
                Ok(state.clone())
            })
            .await
        })
    }
    fn save<'a>(
        &'a self,
        snapshot: &'a Snapshot,
        cancel: &'a CancellationToken,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            encoded_len(snapshot, self.limits)?;
            crate::core::bounded(cancel, self.limits.timeout, async {
                let mut state = self.state.lock().await;
                check_cancel(cancel)?;
                *state = Some(snapshot.clone());
                Ok(())
            })
            .await
        })
    }
}
/// Versioned file-backed contact snapshots. Clones share one blocking worker slot.
///
/// Missing parents are errors; this store never creates arbitrary directories.
/// First publication requires same-filesystem hard links for atomic no-replace
/// ownership. Later recognized updates use atomic rename, never in-place writes.
/// File bytes are synced before publication; power-loss directory durability is
/// filesystem dependent. Failed cleanup is reported and can follow a commit.
#[derive(Clone)]
pub struct FileStore {
    path: Arc<PathBuf>,
    limits: Limits,
    workers: Arc<Semaphore>,
}
impl FileStore {
    /// Configure an absolute owned filename, with no filesystem activity.
    pub fn new(path: impl Into<PathBuf>, limits: Limits) -> Result<Self> {
        let path = path.into();
        if !path.is_absolute()
            || path.file_name().is_none()
            || path.components().any(|part| part == Component::ParentDir)
        {
            return Err(Error::Invalid(
                "DHT state path must be an absolute filename".into(),
            ));
        }
        Ok(Self {
            path: Arc::new(path),
            limits: limits.validate()?,
            workers: Arc::new(Semaphore::new(1)),
        })
    }
    async fn run<T, F, P>(&self, cancel: &CancellationToken, prepare: P) -> Result<T>
    where
        T: Send + 'static,
        P: FnOnce() -> F,
        F: FnOnce(&Path, Limits, &CancellationToken) -> Result<T> + Send + 'static,
    {
        let deadline = tokio::time::Instant::now()
            .checked_add(self.limits.timeout)
            .ok_or_else(|| Error::Invalid("invalid DHT state deadline".into()))?;
        let permit = tokio::select! { biased;
            () = cancel.cancelled() => return Err(Error::Cancelled),
            result = tokio::time::timeout_at(deadline, self.workers.clone().acquire_owned()) => {
                result.map_err(|_| Error::Timeout)?.map_err(|_| Error::Task)?
            }
        };
        let work = prepare();
        let token = cancel.child_token();
        // Dropping a polled caller future cancels its worker, but that worker
        // retains admission until it finishes cleanup, so aborted callers cannot
        // accumulate detached filesystem operations.
        let _on_drop = token.clone().drop_guard();
        let worker_token = token.clone();
        let path = Arc::clone(&self.path);
        let limits = self.limits;
        let mut task = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            check_cancel(&worker_token)?;
            work(&path, limits, &worker_token)
        });
        tokio::select! { biased;
            () = cancel.cancelled() => {
                token.cancel();
                match task.await.map_err(|_| Error::Task)? {
                    Ok(_) | Err(Error::Cancelled) => Err(Error::Cancelled),
                    Err(error) => Err(error),
                }
            },
            () = tokio::time::sleep_until(deadline) => {
                token.cancel();
                match task.await.map_err(|_| Error::Task)? {
                    Ok(_) | Err(Error::Cancelled) => Err(Error::Timeout),
                    Err(error) => Err(error),
                }
            },
            result = &mut task => result.map_err(|_| Error::Task)?,
        }
    }
}
impl Store for FileStore {
    fn load<'a>(&'a self, cancel: &'a CancellationToken) -> StoreFuture<'a, Option<Snapshot>> {
        Box::pin(self.run(cancel, || load_file))
    }
    fn save<'a>(
        &'a self,
        snapshot: &'a Snapshot,
        cancel: &'a CancellationToken,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            encoded_len(snapshot, self.limits)?;
            self.run(cancel, || {
                let snapshot = snapshot.clone();
                move |path: &Path, limits, token: &CancellationToken| {
                    save_file(path, &snapshot, limits, token)
                }
            })
            .await
        })
    }
}
fn check_cancel(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(())
}
fn encoded_len(snapshot: &Snapshot, limits: Limits) -> Result<usize> {
    if snapshot.nodes.len() > limits.max_nodes {
        return Err(Error::Exhausted("DHT routing contacts"));
    }
    let mut length = HEADER;
    for node in &snapshot.nodes {
        if node.port() == 0 {
            return Err(Error::Invalid("DHT contact port must be positive".into()));
        }
        length = length
            .checked_add(if node.is_ipv4() { 7 } else { 27 })
            .ok_or(Error::Exhausted("DHT snapshot bytes"))?;
        if length > limits.max_bytes {
            return Err(Error::Exhausted("DHT snapshot bytes"));
        }
    }
    Ok(length)
}
fn encode(snapshot: &Snapshot, limits: Limits) -> Result<Vec<u8>> {
    let length = encoded_len(snapshot, limits)?;
    let mut bytes = Vec::with_capacity(length);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&[0; 2]);
    bytes.extend_from_slice(&(snapshot.nodes.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&((length - HEADER) as u32).to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    for node in &snapshot.nodes {
        match node {
            SocketAddr::V4(address) => {
                bytes.push(4);
                bytes.extend_from_slice(&address.ip().octets());
                bytes.extend_from_slice(&address.port().to_le_bytes());
            }
            SocketAddr::V6(address) => {
                bytes.push(6);
                bytes.extend_from_slice(&address.ip().octets());
                bytes.extend_from_slice(&address.port().to_le_bytes());
                bytes.extend_from_slice(&address.flowinfo().to_le_bytes());
                bytes.extend_from_slice(&address.scope_id().to_le_bytes());
            }
        }
    }
    let checksum = crc(&bytes);
    bytes[20..24].copy_from_slice(&checksum.to_le_bytes());
    Ok(bytes)
}
fn decode(bytes: &[u8], limits: Limits) -> Result<Snapshot> {
    let bad = || Error::Invalid("invalid DHT contact snapshot".into());
    if bytes.len() > limits.max_bytes {
        return Err(Error::Exhausted("DHT snapshot bytes"));
    }
    if bytes.len() < HEADER || &bytes[..8] != MAGIC {
        return Err(bad());
    }
    if u16::from_le_bytes([bytes[8], bytes[9]]) != VERSION {
        return Err(Error::Unsupported("DHT contact snapshot version"));
    }
    if bytes[10..12] != [0, 0] {
        return Err(bad());
    }
    let count = u32::from_le_bytes(bytes[12..16].try_into().map_err(|_| bad())?) as usize;
    let body = u32::from_le_bytes(bytes[16..20].try_into().map_err(|_| bad())?) as usize;
    if count > limits.max_nodes || count > body / 7 {
        return Err(Error::Exhausted("DHT routing contacts"));
    }
    if body != bytes.len() - HEADER {
        return Err(bad());
    }
    let expected = u32::from_le_bytes(bytes[20..24].try_into().map_err(|_| bad())?);
    if crc(bytes) != expected {
        return Err(bad());
    }
    let mut offset = HEADER;
    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        let kind = *bytes.get(offset).ok_or_else(bad)?;
        let width = match kind {
            4 => 7,
            6 => 27,
            _ => return Err(bad()),
        };
        let record = bytes.get(offset..offset + width).ok_or_else(bad)?;
        let node = if kind == 4 {
            SocketAddr::from((
                Ipv4Addr::new(record[1], record[2], record[3], record[4]),
                u16::from_le_bytes([record[5], record[6]]),
            ))
        } else {
            SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(<[u8; 16]>::try_from(&record[1..17]).map_err(|_| bad())?),
                u16::from_le_bytes([record[17], record[18]]),
                u32::from_le_bytes(record[19..23].try_into().map_err(|_| bad())?),
                u32::from_le_bytes(record[23..27].try_into().map_err(|_| bad())?),
            ))
        };
        if node.port() == 0 {
            return Err(bad());
        }
        nodes.push(node);
        offset += width;
    }
    if offset != bytes.len() {
        return Err(bad());
    }
    Ok(Snapshot { nodes })
}
fn crc(bytes: &[u8]) -> u32 {
    // Standard reflected CRC-32. The checksum field itself is treated as zero.
    let mut value = u32::MAX;
    for (offset, byte) in bytes.iter().enumerate() {
        value ^= u32::from(if (20..24).contains(&offset) { 0 } else { *byte });
        for _ in 0..8 {
            value = (value >> 1) ^ (0xedb8_8320 & (0u32.wrapping_sub(value & 1)));
        }
    }
    !value
}
fn load_file(path: &Path, limits: Limits, token: &CancellationToken) -> Result<Option<Snapshot>> {
    check_cancel(token)?;
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.file_type().is_file() {
        return Err(Error::Invalid(
            "DHT state path is not an owned regular snapshot".into(),
        ));
    }
    if metadata.len() > limits.max_bytes as u64 {
        return Err(Error::Exhausted("DHT snapshot bytes"));
    }
    let mut file = File::open(path)?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    let mut chunk = [0u8; 4096];
    loop {
        check_cancel(token)?;
        let count = file.read(&mut chunk)?;
        if count == 0 {
            break;
        }
        if count > limits.max_bytes.saturating_sub(bytes.len()) {
            return Err(Error::Exhausted("DHT snapshot bytes"));
        }
        bytes
            .try_reserve_exact(count)
            .map_err(|_| Error::Exhausted("DHT snapshot allocation"))?;
        bytes.extend_from_slice(&chunk[..count]);
    }
    check_cancel(token)?;
    decode(&bytes, limits).map(Some)
}
struct Temporary(Option<PathBuf>);
impl Temporary {
    fn cleanup(mut self) -> Result<()> {
        if let Some(path) = self.0.take() {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}
impl Drop for Temporary {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}
fn save_file(
    path: &Path,
    snapshot: &Snapshot,
    limits: Limits,
    token: &CancellationToken,
) -> Result<()> {
    // Refuse to replace unrecognized/user-owned data before allocating staging.
    load_file(path, limits, token)?;
    let bytes = encode(snapshot, limits)?;
    let parent = path
        .parent()
        .ok_or_else(|| Error::Invalid("DHT state needs a parent".into()))?;
    let temporary = parent.join(format!(".streamforge-dht-{}.tmp", uuid::Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary)?;
    let owned = Temporary(Some(temporary.clone()));
    let written = (|| {
        for chunk in bytes.chunks(4096) {
            check_cancel(token)?;
            file.write_all(chunk)?;
        }
        file.sync_all()?;
        check_cancel(token)
    })();
    drop(file);
    let result = written.and_then(|()| {
        // Revalidate just before commit, including a competing store's publication.
        let existing = load_file(path, limits, token)?;
        check_cancel(token)?;
        if existing.is_some() {
            std::fs::rename(&temporary, path)?;
        } else {
            match std::fs::hard_link(&temporary, path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    // A legitimate concurrent store may have committed first. An
                    // unrelated creator remains protected by full format validation.
                    load_file(path, limits, token)?
                        .ok_or_else(|| Error::Invalid("DHT state changed during commit".into()))?;
                    check_cancel(token)?;
                    std::fs::rename(&temporary, path)?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    });
    owned.cleanup()?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot(port: u16) -> Snapshot {
        Snapshot {
            nodes: vec![
                SocketAddr::from(([8, 8, 8, 8], port)),
                "[2001:4860:4860::8888]:6881".parse().unwrap(),
            ],
        }
    }
    #[tokio::test]
    async fn memory_state_is_bounded_and_cancelled_without_commit() {
        let store = MemoryStore::new(Limits::default()).unwrap();
        let token = CancellationToken::new();
        assert!(store.load(&token).await.unwrap().is_none());
        let state = snapshot(6881);
        store.save(&state, &token).await.unwrap();
        assert!(store.load(&token).await.unwrap().unwrap() == state);
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(matches!(
            store.save(&snapshot(6999), &cancelled).await,
            Err(Error::Cancelled)
        ));
        assert!(store.load(&token).await.unwrap().unwrap() == state);
        let small = MemoryStore::new(Limits {
            max_nodes: 1,
            ..Limits::default()
        })
        .unwrap();
        assert!(matches!(
            small.save(&state, &token).await,
            Err(Error::Exhausted(_))
        ));
    }
    #[test]
    fn binary_format_checks_version_lengths_checksum_and_full_ipv6() {
        let state = Snapshot {
            nodes: vec![SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::LOCALHOST,
                6881,
                2,
                3,
            ))],
        };
        let bytes = encode(&state, Limits::default()).unwrap();
        assert!(decode(&bytes, Limits::default()).unwrap() == state);
        for length in 0..bytes.len() {
            assert!(decode(&bytes[..length], Limits::default()).is_err());
        }
        let mut corrupt = bytes.clone();
        corrupt[HEADER + 2] ^= 1;
        assert!(matches!(
            decode(&corrupt, Limits::default()),
            Err(Error::Invalid(_))
        ));
        let mut version = bytes;
        version[8] = 2;
        assert!(matches!(
            decode(&version, Limits::default()),
            Err(Error::Unsupported(_))
        ));
        assert!(FileStore::new("relative.bin", Limits::default()).is_err());
        assert!(
            MemoryStore::new(Limits {
                max_bytes: HEADER - 1,
                ..Limits::default()
            })
            .is_err()
        );
    }
    #[tokio::test]
    async fn file_snapshots_survive_restart_and_leave_no_staging_files() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("contacts.bin");
        let token = CancellationToken::new();
        let store = FileStore::new(&path, Limits::default()).unwrap();
        assert!(store.load(&token).await.unwrap().is_none());
        let first = snapshot(6881);
        store.save(&first, &token).await.unwrap();
        let restored = FileStore::new(&path, Limits::default()).unwrap();
        assert!(restored.load(&token).await.unwrap().unwrap() == first);
        let second = snapshot(6882);
        restored.save(&second, &token).await.unwrap();
        assert!(store.load(&token).await.unwrap().unwrap() == second);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }
    #[tokio::test]
    async fn concurrent_independent_writers_publish_only_complete_snapshots() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("contacts.bin");
        let first = FileStore::new(&path, Limits::default()).unwrap();
        let second = FileStore::new(&path, Limits::default()).unwrap();
        let token = CancellationToken::new();
        let a = snapshot(6881);
        let b = snapshot(6882);
        let (left, right) = tokio::join!(first.save(&a, &token), second.save(&b, &token));
        left.unwrap();
        right.unwrap();
        let loaded = first.load(&token).await.unwrap().unwrap();
        assert!(loaded == a || loaded == b);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }
    #[tokio::test]
    async fn unrelated_corrupt_oversized_and_cancelled_files_are_preserved() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("owned-by-user.bin");
        let token = CancellationToken::new();
        let store = FileStore::new(&path, Limits::default()).unwrap();
        tokio::fs::write(&path, b"unrelated user bytes")
            .await
            .unwrap();
        assert!(store.save(&snapshot(6881), &token).await.is_err());
        assert_eq!(
            tokio::fs::read(&path).await.unwrap(),
            b"unrelated user bytes"
        );
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(matches!(
            store.load(&cancelled).await,
            Err(Error::Cancelled)
        ));
        let oversized = directory.path().join("oversized.bin");
        tokio::fs::write(&oversized, vec![0; Limits::default().max_bytes + 1])
            .await
            .unwrap();
        let oversized_store = FileStore::new(&oversized, Limits::default()).unwrap();
        assert!(matches!(
            oversized_store.load(&token).await,
            Err(Error::Exhausted(_))
        ));
        assert!(oversized_store.save(&snapshot(6881), &token).await.is_err());
        assert_eq!(
            tokio::fs::metadata(oversized).await.unwrap().len(),
            (Limits::default().max_bytes + 1) as u64
        );
    }
    #[tokio::test]
    async fn concurrent_readers_never_observe_partial_publication() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("contacts.bin");
        let writer = FileStore::new(&path, Limits::default()).unwrap();
        let reader = FileStore::new(&path, Limits::default()).unwrap();
        let token = CancellationToken::new();
        writer.save(&snapshot(6881), &token).await.unwrap();
        let writing = async {
            for index in 0..32 {
                writer
                    .save(&snapshot(6881 + index % 2), &token)
                    .await
                    .unwrap();
            }
        };
        let reading = async {
            for _ in 0..64 {
                let state = reader.load(&token).await.unwrap().unwrap();
                assert!(state == snapshot(6881) || state == snapshot(6882));
            }
        };
        tokio::join!(writing, reading);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }
    #[tokio::test]
    async fn dropped_callers_retain_worker_admission_until_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let store = FileStore::new(
            directory.path().join("contacts.bin"),
            Limits {
                timeout: Duration::from_millis(100),
                ..Limits::default()
            },
        )
        .unwrap();
        let worker = store.clone();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let operation = tokio::spawn(async move {
            worker
                .run(&CancellationToken::new(), || {
                    move |_, _, token| {
                        entered_tx.send(()).unwrap();
                        release_rx.blocking_recv().unwrap();
                        check_cancel(token)
                    }
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        operation.abort();
        assert!(operation.await.unwrap_err().is_cancelled());
        assert_eq!(store.workers.available_permits(), 0);
        assert!(matches!(
            store.load(&CancellationToken::new()).await,
            Err(Error::Timeout)
        ));
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while store.workers.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            store
                .load(&CancellationToken::new())
                .await
                .unwrap()
                .is_none()
        );
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn symbolic_links_are_never_followed_or_removed() {
        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("user.bin");
        let link = directory.path().join("contacts.bin");
        tokio::fs::write(&user, b"preserve me").await.unwrap();
        std::os::unix::fs::symlink(&user, &link).unwrap();
        let store = FileStore::new(&link, Limits::default()).unwrap();
        let token = CancellationToken::new();
        assert!(store.load(&token).await.is_err());
        assert!(store.save(&snapshot(6881), &token).await.is_err());
        assert_eq!(tokio::fs::read(user).await.unwrap(), b"preserve me");
        assert!(
            std::fs::symlink_metadata(link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
}
