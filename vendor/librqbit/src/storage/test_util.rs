// A storage that records what reached it, to check the wrappers around one against.
//
// A middleware is transparent: anything it has no opinion about has to reach what it
// wraps. The methods that make that easy to get wrong are the ones [`TorrentStorage`]
// gives a default, because forgetting one still compiles and then answers something
// plausible of its own instead of asking the storage underneath.

use std::{
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use librqbit_core::{
    constants::CHUNK_SIZE,
    lengths::{Lengths, ValidPieceIndex},
};
use parking_lot::Mutex;

use crate::{ManagedTorrentShared, TorrentMetadata, storage::TorrentStorage};

pub(crate) const PIECE_LEN: u32 = CHUNK_SIZE * 2;
pub(crate) const NUM_PIECES: u32 = 2;

pub(crate) fn lengths() -> Lengths {
    Lengths::new(PIECE_LEN as u64 * NUM_PIECES as u64, PIECE_LEN).unwrap()
}

pub(crate) fn piece(id: u32) -> ValidPieceIndex {
    lengths().validate_piece_index(id).unwrap()
}

#[derive(Default)]
pub(crate) struct Probe {
    /// The pieces on_piece_completed() was called for, in order.
    pub completed: Mutex<Vec<u32>>,
    pub evicted: Mutex<Vec<u32>>,
    pub completion_attempts: Mutex<Vec<u32>>,
    pub completion_failures: AtomicUsize,
}

impl TorrentStorage for Probe {
    fn supports_piece_eviction(&self) -> bool {
        true
    }

    fn evict_piece(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        self.evicted.lock().push(piece.get());
        Ok(())
    }

    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, _file_id: usize, _offset: u64, _buf: &mut [u8]) -> anyhow::Result<()> {
        Ok(())
    }

    fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        anyhow::bail!("not used")
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.completion_attempts.lock().push(piece_index.get());

        if self
            .completion_failures
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            anyhow::bail!("injected storage completion failure");
        }

        self.completed.lock().push(piece_index.get());
        Ok(())
    }
}

// Everything a wrapper has to pass through to the storage it wraps and can't decide on
// its own. Called from each middleware's own tests, where its private fields are.
pub(crate) fn assert_forwards_defaults<S: TorrentStorage>(storage: &S, probe: &Probe) {
    storage.on_piece_completed(piece(1)).unwrap();
    assert_eq!(
        *probe.completed.lock(),
        vec![1],
        "on_piece_completed() didn't reach the storage: a store that makes a piece \
         visible there never gets told"
    );
}

/// Assert that an eviction-capable wrapper forwards eviction.
pub(crate) fn assert_forwards_eviction<S: TorrentStorage>(storage: &S, probe: &Probe) {
    assert!(storage.supports_piece_eviction());

    storage.evict_piece(piece(1)).unwrap();

    assert_eq!(
        *probe.evicted.lock(),
        vec![1],
        "piece eviction did not reach the underlying storage"
    );
}

#[cfg(test)]
mod completion_failure_tests {
    use super::*;

    #[test]
    fn failed_completion_does_not_publish_piece() {
        let storage = Probe::default();

        storage.completion_failures.store(1, Ordering::Release);

        assert!(storage.on_piece_completed(piece(0)).is_err());

        assert!(storage.completed.lock().is_empty());
        assert_eq!(*storage.completion_attempts.lock(), vec![0]);
    }

    #[test]
    fn failed_completion_can_be_retried() {
        let storage = Probe::default();

        storage.completion_failures.store(1, Ordering::Release);

        assert!(storage.on_piece_completed(piece(0)).is_err());
        assert!(storage.on_piece_completed(piece(0)).is_ok());

        assert_eq!(*storage.completed.lock(), vec![0]);
        assert_eq!(*storage.completion_attempts.lock(), vec![0, 0]);
    }

    #[test]
    fn multiple_failures_are_consumed_exactly() {
        let storage = Probe::default();

        storage.completion_failures.store(3, Ordering::Release);

        for _ in 0..3 {
            assert!(storage.on_piece_completed(piece(0)).is_err());
        }

        assert!(storage.completed.lock().is_empty());

        assert!(storage.on_piece_completed(piece(0)).is_ok());

        assert_eq!(*storage.completed.lock(), vec![0]);
        assert_eq!(storage.completion_attempts.lock().len(), 4);
    }

    #[test]
    fn default_storage_has_no_injected_failures() {
        let storage = Probe::default();

        assert!(storage.on_piece_completed(piece(0)).is_ok());
        assert!(storage.on_piece_completed(piece(1)).is_ok());

        assert_eq!(*storage.completed.lock(), vec![0, 1]);
    }

    #[test]
    fn concurrent_completion_consumes_failure_once() {
        let storage = Probe::default();

        storage.completion_failures.store(1, Ordering::Release);

        let (first, second) = std::thread::scope(|scope| {
            let first = scope.spawn(|| storage.on_piece_completed(piece(0)));

            let second = scope.spawn(|| storage.on_piece_completed(piece(1)));

            (first.join().unwrap(), second.join().unwrap())
        });

        assert_ne!(first.is_ok(), second.is_ok());

        assert_eq!(storage.completed.lock().len(), 1);
        assert_eq!(storage.completion_attempts.lock().len(), 2);

        assert_eq!(storage.completion_failures.load(Ordering::Acquire), 0);
    }
}
