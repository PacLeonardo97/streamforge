//! Synchronization between progressive readers and eviction.

use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Coordinates concurrent reads and exclusive eviction.
#[derive(Default)]
pub(crate) struct PieceAccess {
    lock: RwLock<()>,
}

impl PieceAccess {
    /// Acquire shared access for the duration of a read.
    pub(crate) fn read(&self) -> anyhow::Result<RwLockReadGuard<'_, ()>> {
        self.lock
            .read()
            .map_err(|_| anyhow::anyhow!("piece access lock poisoned"))
    }

    /// Attempt exclusive access without blocking active readers.
    pub(crate) fn try_evict(&self) -> anyhow::Result<Option<RwLockWriteGuard<'_, ()>>> {
        match self.lock.try_write() {
            Ok(guard) => Ok(Some(guard)),
            Err(std::sync::TryLockError::WouldBlock) => Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => {
                anyhow::bail!("piece access lock poisoned")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    #[test]
    fn eviction_is_available_without_readers() {
        let access = PieceAccess::default();

        assert!(access.try_evict().unwrap().is_some());
    }

    #[test]
    fn multiple_readers_can_share_access() {
        let access = PieceAccess::default();

        let first = access.read().unwrap();
        let second = access.read().unwrap();

        assert!(access.try_evict().unwrap().is_none());

        drop(first);

        assert!(access.try_evict().unwrap().is_none());

        drop(second);

        assert!(access.try_evict().unwrap().is_some());
    }

    #[test]
    fn active_reader_blocks_eviction_across_threads() {
        let access = Arc::new(PieceAccess::default());

        let ready = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));

        let reader_access = Arc::clone(&access);
        let reader_ready = Arc::clone(&ready);
        let reader_release = Arc::clone(&release);

        let reader = std::thread::spawn(move || {
            let guard = reader_access.read().unwrap();

            reader_ready.wait();
            reader_release.wait();

            drop(guard);
        });

        ready.wait();

        let blocked = access.try_evict().unwrap().is_none();

        release.wait();

        reader.join().unwrap();

        assert!(blocked);
        assert!(access.try_evict().unwrap().is_some());
    }

    #[test]
    fn concurrent_evictions_are_exclusive() {
        let access = Arc::new(PieceAccess::default());

        let guard = access.try_evict().unwrap().unwrap();

        let other = Arc::clone(&access);

        let blocked = std::thread::spawn(move || other.try_evict().unwrap().is_none())
            .join()
            .unwrap();

        assert!(blocked);

        drop(guard);

        assert!(access.try_evict().unwrap().is_some());
    }

    #[test]
    fn independent_pieces_do_not_block_each_other() {
        let first = PieceAccess::default();
        let second = PieceAccess::default();

        let reader = first.read().unwrap();

        assert!(first.try_evict().unwrap().is_none());
        assert!(second.try_evict().unwrap().is_some());

        drop(reader);
    }
}
