use librqbit::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage},
};
use librqbit_core::lengths::ValidPieceIndex;
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use streamforge_core::{Budget, Reservation};

#[derive(Clone)]
pub(crate) struct MemoryFactory {
    pub budget: Budget,
    pub max_files: usize,
    pub max_piece: u32,
    pub state: Arc<Mutex<Option<Arc<Data>>>>,
}
pub(crate) struct Data {
    files: Vec<Mutex<Vec<u8>>>,
    verified: Mutex<Vec<bool>>,
    piece_length: u32,
    total: u64,
    _reservation: Reservation,
}
impl Data {
    pub fn contiguous(&self, position: u64, end: u64) -> u64 {
        let Ok(verified) = self.verified.lock() else {
            return 0;
        };
        let mut cursor = position;
        while cursor < end {
            let index = (cursor / u64::from(self.piece_length)) as usize;
            if !verified.get(index).copied().unwrap_or(false) {
                break;
            }
            cursor = ((index as u64 + 1) * u64::from(self.piece_length))
                .min(end)
                .min(self.total);
        }
        cursor.saturating_sub(position)
    }
}
pub(crate) struct Memory {
    data: Mutex<Option<Arc<Data>>>,
}
impl Memory {
    fn data(&self) -> anyhow::Result<Arc<Data>> {
        self.data
            .lock()
            .map_err(|_| anyhow::anyhow!("storage ownership poisoned"))?
            .clone()
            .ok_or_else(|| anyhow::anyhow!("storage transferred"))
    }
}
impl StorageFactory for MemoryFactory {
    type Storage = Memory;
    fn create(
        &self,
        _: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Memory> {
        anyhow::ensure!(
            metadata.file_infos.len() <= self.max_files,
            "file count exceeds budget"
        );
        anyhow::ensure!(
            metadata.info.info().piece_length <= self.max_piece,
            "piece length exceeds budget"
        );
        let total = metadata.lengths().total_length();
        let pieces = metadata.lengths().total_pieces() as usize;
        let overhead = (metadata.file_infos.len() as u64)
            .checked_mul(128)
            .and_then(|x| x.checked_add(pieces as u64))
            .ok_or_else(|| anyhow::anyhow!("storage accounting overflow"))?;
        let reservation = self.budget.reserve(
            total
                .checked_add(overhead)
                .ok_or_else(|| anyhow::anyhow!("storage accounting overflow"))?,
        )?;
        let mut files = Vec::new();
        files.try_reserve_exact(metadata.file_infos.len())?;
        for file in &metadata.file_infos {
            let text = file.relative_filename.to_string_lossy();
            anyhow::ensure!(super::safe_path(&text), "unsafe torrent path");
            let length = usize::try_from(file.len)?;
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(length)?;
            bytes.resize(length, 0);
            files.push(Mutex::new(bytes));
        }
        let mut verified = Vec::new();
        verified.try_reserve_exact(pieces)?;
        verified.resize(pieces, false);
        let data = Arc::new(Data {
            files,
            verified: Mutex::new(verified),
            piece_length: metadata.info.info().piece_length,
            total,
            _reservation: reservation,
        });
        *self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("storage state poisoned"))? = Some(data.clone());
        Ok(Memory {
            data: Mutex::new(Some(data)),
        })
    }
    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}
impl TorrentStorage for Memory {
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
        Ok(())
    }
    fn pread_exact(&self, id: usize, offset: u64, out: &mut [u8]) -> anyhow::Result<()> {
        let data = self.data()?;
        let file = data
            .files
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("invalid file ID"))?
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;
        let start = usize::try_from(offset)?;
        let end = start
            .checked_add(out.len())
            .ok_or_else(|| anyhow::anyhow!("offset overflow"))?;
        out.copy_from_slice(
            file.get(start..end)
                .ok_or_else(|| anyhow::anyhow!("read out of bounds"))?,
        );
        Ok(())
    }
    fn pwrite_all(&self, id: usize, offset: u64, input: &[u8]) -> anyhow::Result<()> {
        let data = self.data()?;
        let mut file = data
            .files
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("invalid file ID"))?
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;
        let start = usize::try_from(offset)?;
        let end = start
            .checked_add(input.len())
            .ok_or_else(|| anyhow::anyhow!("offset overflow"))?;
        file.get_mut(start..end)
            .ok_or_else(|| anyhow::anyhow!("write out of bounds"))?
            .copy_from_slice(input);
        Ok(())
    }
    fn ensure_file_length(&self, id: usize, length: u64) -> anyhow::Result<()> {
        let data = self.data()?;
        let file = data
            .files
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("invalid file ID"))?
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;
        anyhow::ensure!(file.len() as u64 == length, "file resize rejected");
        Ok(())
    }
    fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
        Ok(())
    }
    fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
        Ok(())
    }
    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Memory {
            data: Mutex::new(Some(
                self.data
                    .lock()
                    .map_err(|_| anyhow::anyhow!("storage ownership poisoned"))?
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("storage already transferred"))?,
            )),
        }))
    }
    fn on_piece_completed(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        let data = self.data()?;
        let mut verified = data
            .verified
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;
        *verified
            .get_mut(piece.get_usize())
            .ok_or_else(|| anyhow::anyhow!("invalid piece"))? = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn storage_transfer_invalidates_previous_owner_and_preserves_budget() {
        let budget = Budget::new("test storage", 3);
        let storage = Memory {
            data: Mutex::new(Some(Arc::new(Data {
                files: vec![Mutex::new(vec![0; 3])],
                verified: Mutex::new(vec![false]),
                piece_length: 3,
                total: 3,
                _reservation: budget.reserve(3).unwrap(),
            }))),
        };
        storage.pwrite_all(0, 0, &[1, 2, 3]).unwrap();
        assert!(storage.pwrite_all(0, 2, &[7, 8]).is_err());
        assert!(storage.ensure_file_length(0, 4).is_err());
        let transferred = storage.take().unwrap();
        assert!(storage.pread_exact(0, 0, &mut [0; 3]).is_err());
        assert!(storage.take().is_err());
        drop(storage);
        assert_eq!(budget.used(), 3);
        let mut bytes = [0; 3];
        transferred.pread_exact(0, 0, &mut bytes).unwrap();
        assert_eq!(bytes, [1, 2, 3]);
        drop(transferred);
        assert_eq!(budget.used(), 0);
    }
}
