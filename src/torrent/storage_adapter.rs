//! Adapter between file-relative torrent I/O and bounded piece storage.

use super::piece_storage::PieceStorage;
use crate::core::Budget;
use librqbit::{ManagedTorrentShared, TorrentMetadata, storage::TorrentStorage};
use librqbit_core::lengths::ValidPieceIndex;
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, Copy)]
struct FileRange {
    offset: u64,
    length: u64,
}

pub(super) struct Data {
    storage: PieceStorage,
    files: Vec<FileRange>,
}

impl Data {
    pub(super) fn contiguous(&self, start: u64, end: u64) -> anyhow::Result<u64> {
        self.storage.contiguous(start, end)
    }

    fn absolute_offset(&self, id: usize, offset: u64, length: usize) -> anyhow::Result<u64> {
        let file = self
            .files
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("invalid file ID"))?;

        let end = offset
            .checked_add(u64::try_from(length)?)
            .ok_or_else(|| anyhow::anyhow!("file range overflow"))?;

        anyhow::ensure!(end <= file.length, "file range exceeds declared length");

        file.offset
            .checked_add(offset)
            .ok_or_else(|| anyhow::anyhow!("absolute offset overflow"))
    }
}

pub(super) struct ProgressiveStorage {
    data: Mutex<Option<Arc<Data>>>,
}

impl ProgressiveStorage {
    fn new(
        budget: Budget,
        total: u64,
        piece_size: u64,
        files: Vec<FileRange>,
    ) -> anyhow::Result<Self> {
        let mut cursor = 0u64;

        for file in &files {
            anyhow::ensure!(file.offset == cursor, "invalid file layout");

            cursor = cursor
                .checked_add(file.length)
                .ok_or_else(|| anyhow::anyhow!("file layout overflow"))?;
        }

        anyhow::ensure!(cursor == total, "file layout does not match torrent length");

        Ok(Self {
            data: Mutex::new(Some(Arc::new(Data {
                storage: PieceStorage::new(budget, total, piece_size)?,
                files,
            }))),
        })
    }

    fn data(&self) -> anyhow::Result<Arc<Data>> {
        self.data
            .lock()
            .map_err(|_| anyhow::anyhow!("storage ownership poisoned"))?
            .clone()
            .ok_or_else(|| anyhow::anyhow!("storage transferred"))
    }

    #[cfg(test)]
    fn admit_piece(&self, id: u32) -> anyhow::Result<()> {
        self.data()?.storage.admit(id)
    }

    #[cfg(test)]
    fn discard_piece(&self, id: u32) -> anyhow::Result<bool> {
        self.data()?.storage.discard_unverified(id)
    }

    #[cfg(test)]
    fn read_verified(&self, id: usize, offset: u64, output: &mut [u8]) -> anyhow::Result<()> {
        let data = self.data()?;
        let absolute = data.absolute_offset(id, offset, output.len())?;

        data.storage.read_at(absolute, output, true)
    }

    #[cfg(test)]
    fn used_bytes(&self) -> anyhow::Result<u64> {
        Ok(self.data()?.storage.used_bytes())
    }
}

impl TorrentStorage for ProgressiveStorage {
    fn requires_piece_admission(&self) -> bool {
        true
    }

    fn try_admit_piece(&self, piece: ValidPieceIndex) -> anyhow::Result<bool> {
        self.data()?.storage.try_admit(piece.get())
    }

    fn discard_incomplete_piece(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        self.data()?.storage.discard_unverified(piece.get())?;

        Ok(())
    }

    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
        self.data()?;
        Ok(())
    }

    fn pread_exact(&self, id: usize, offset: u64, output: &mut [u8]) -> anyhow::Result<()> {
        let data = self.data()?;
        let absolute = data.absolute_offset(id, offset, output.len())?;

        // The transport also uses this method for hash verification.
        // External readers must separately enforce verified availability.
        data.storage.read_at(absolute, output, false)
    }

    fn pwrite_all(&self, id: usize, offset: u64, input: &[u8]) -> anyhow::Result<()> {
        let data = self.data()?;
        let absolute = data.absolute_offset(id, offset, input.len())?;

        data.storage.write_at(absolute, input)
    }

    fn ensure_file_length(&self, id: usize, length: u64) -> anyhow::Result<()> {
        let data = self.data()?;

        let file = data
            .files
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("invalid file ID"))?;

        anyhow::ensure!(file.length == length, "file resize rejected");

        Ok(())
    }

    fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let data = self
            .data
            .lock()
            .map_err(|_| anyhow::anyhow!("storage ownership poisoned"))?
            .take()
            .ok_or_else(|| anyhow::anyhow!("storage already transferred"))?;

        Ok(Box::new(Self {
            data: Mutex::new(Some(data)),
        }))
    }

    fn on_piece_completed(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        self.data()?.storage.mark_verified(piece.get())
    }

    fn supports_piece_eviction(&self) -> bool {
        true
    }

    fn evict_piece(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.data()?.storage.evict_verified(piece.get())?,
            "verified piece is missing"
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn storage() -> ProgressiveStorage {
        ProgressiveStorage::new(
            Budget::new("adapter", 8),
            12,
            4,
            vec![
                FileRange {
                    offset: 0,
                    length: 3,
                },
                FileRange {
                    offset: 3,
                    length: 5,
                },
                FileRange {
                    offset: 8,
                    length: 4,
                },
            ],
        )
        .unwrap()
    }

    #[test]
    fn boxed_progressive_storage_requires_admission() {
        let storage: Box<dyn TorrentStorage> = Box::new(storage());

        assert!(storage.requires_piece_admission());
        assert!(storage.supports_piece_eviction());
    }

    #[test]
    fn initialization_does_not_allocate_payload() {
        assert_eq!(storage().used_bytes().unwrap(), 0);
    }

    #[test]
    fn translates_file_relative_offsets() {
        let storage = storage();
        storage.admit_piece(0).unwrap();
        storage.admit_piece(1).unwrap();

        storage.pwrite_all(1, 0, &[1, 2, 3, 4, 5]).unwrap();

        let mut output = [0; 5];

        storage.pread_exact(1, 0, &mut output).unwrap();

        assert_eq!(output, [1, 2, 3, 4, 5]);
        assert_eq!(storage.used_bytes().unwrap(), 8);
    }

    #[test]
    fn files_can_share_a_piece() {
        let storage = storage();
        storage.admit_piece(0).unwrap();

        storage.pwrite_all(0, 0, &[1, 2, 3]).unwrap();
        storage.pwrite_all(1, 0, &[4]).unwrap();

        let mut output = [0; 4];

        storage
            .data()
            .unwrap()
            .storage
            .read_at(0, &mut output, false)
            .unwrap();

        assert_eq!(output, [1, 2, 3, 4]);
        assert_eq!(storage.used_bytes().unwrap(), 4);
    }

    #[test]
    fn file_boundaries_are_enforced() {
        let storage = storage();
        storage.admit_piece(0).unwrap();

        assert!(storage.pwrite_all(0, 2, &[1, 2]).is_err());

        let mut output = [99; 2];

        assert!(storage.pread_exact(0, 2, &mut output).is_err());
        assert_eq!(output, [99; 2]);
    }

    #[test]
    fn invalid_file_ids_are_rejected() {
        let storage = storage();

        assert!(storage.pread_exact(99, 0, &mut []).is_err());
        assert!(storage.pwrite_all(99, 0, &[]).is_err());
    }

    #[test]
    fn storage_capacity_is_shared_across_files() {
        let storage = storage();

        storage.admit_piece(0).unwrap();
        storage.admit_piece(1).unwrap();

        assert!(storage.admit_piece(2).is_err());
        assert_eq!(storage.used_bytes().unwrap(), 8);
    }

    #[test]
    fn writes_require_prior_admission() {
        let storage = storage();

        assert!(storage.pwrite_all(0, 0, &[1]).is_err());
        assert_eq!(storage.used_bytes().unwrap(), 0);
    }

    #[test]
    fn hash_reads_and_verified_reads_are_distinct() {
        let storage = storage();
        storage.admit_piece(0).unwrap();

        storage.pwrite_all(0, 0, &[42]).unwrap();

        let mut output = [0];

        storage.pread_exact(0, 0, &mut output).unwrap();
        assert_eq!(output, [42]);

        assert!(storage.read_verified(0, 0, &mut output).is_err());

        storage.data().unwrap().storage.mark_verified(0).unwrap();

        storage.read_verified(0, 0, &mut output).unwrap();
        assert_eq!(output, [42]);
    }

    #[test]
    fn discarded_partial_piece_releases_capacity() {
        let storage = storage();

        storage.admit_piece(0).unwrap();
        storage.pwrite_all(0, 0, &[42]).unwrap();

        assert!(storage.discard_piece(0).unwrap());
        assert_eq!(storage.used_bytes().unwrap(), 0);
    }

    #[test]
    fn file_resize_is_rejected() {
        let storage = storage();

        assert!(storage.ensure_file_length(0, 3).is_ok());
        assert!(storage.ensure_file_length(0, 4).is_err());
        assert!(storage.ensure_file_length(99, 0).is_err());
    }

    #[test]
    fn ownership_transfer_preserves_data_and_budget() {
        let storage = storage();

        storage.admit_piece(0).unwrap();
        storage.pwrite_all(0, 0, &[42]).unwrap();

        let transferred = storage.take().unwrap();

        assert!(storage.take().is_err());
        assert!(storage.pread_exact(0, 0, &mut [0]).is_err());

        let mut output = [0];

        transferred.pread_exact(0, 0, &mut output).unwrap();

        assert_eq!(output, [42]);
        assert!(transferred.supports_piece_eviction());
    }

    #[test]
    fn dropping_transferred_storage_releases_budget() {
        let budget = Budget::new("transfer", 4);

        let storage = ProgressiveStorage::new(
            budget.clone(),
            4,
            4,
            vec![FileRange {
                offset: 0,
                length: 4,
            }],
        )
        .unwrap();

        storage.admit_piece(0).unwrap();

        let transferred = storage.take().unwrap();

        drop(storage);
        assert_eq!(budget.used(), 4);

        drop(transferred);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn rejects_invalid_file_layout() {
        let result = ProgressiveStorage::new(
            Budget::new("invalid", 4),
            4,
            4,
            vec![FileRange {
                offset: 1,
                length: 4,
            }],
        );

        assert!(result.is_err());
    }

    #[test]
    fn supports_empty_files() {
        let storage = ProgressiveStorage::new(
            Budget::new("empty file", 4),
            4,
            4,
            vec![
                FileRange {
                    offset: 0,
                    length: 0,
                },
                FileRange {
                    offset: 0,
                    length: 4,
                },
            ],
        )
        .unwrap();

        storage.pread_exact(0, 0, &mut []).unwrap();
        assert!(storage.pwrite_all(0, 0, &[1]).is_err());

        storage.admit_piece(0).unwrap();
        storage.pwrite_all(1, 0, &[42]).unwrap();
    }
}

#[derive(Clone)]
pub(super) struct ProgressiveStorageFactory {
    budget: Budget,
    max_files: usize,
    max_piece: u64,
    state: Option<Arc<Mutex<Option<Arc<Data>>>>>,
}

impl ProgressiveStorageFactory {
    pub(super) fn new(budget: Budget, max_files: usize, max_piece: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(max_files > 0, "file limit must be positive");

        anyhow::ensure!(max_piece > 0, "piece limit must be positive");

        Ok(Self {
            budget,
            max_files,
            max_piece,
            state: None,
        })
    }

    pub(super) fn with_state(mut self, state: Arc<Mutex<Option<Arc<Data>>>>) -> Self {
        self.state = Some(state);
        self
    }

    fn create_from_layout<'a>(
        &self,
        total: u64,
        piece_size: u64,
        entries: impl IntoIterator<Item = (&'a str, u64)>,
    ) -> anyhow::Result<ProgressiveStorage> {
        anyhow::ensure!(
            piece_size > 0 && piece_size <= self.max_piece,
            "piece length exceeds configured limit"
        );

        let mut files = Vec::new();
        let mut offset = 0u64;

        for (path, length) in entries {
            anyhow::ensure!(
                files.len() < self.max_files,
                "file count exceeds configured limit"
            );

            anyhow::ensure!(super::safe_path(path), "unsafe torrent path");

            let next = offset
                .checked_add(length)
                .ok_or_else(|| anyhow::anyhow!("file layout overflow"))?;

            anyhow::ensure!(next <= total, "file layout exceeds torrent length");

            files.try_reserve(1)?;

            files.push(FileRange { offset, length });

            offset = next;
        }

        anyhow::ensure!(!files.is_empty(), "torrent contains no files");

        anyhow::ensure!(offset == total, "file layout does not match torrent length");

        let storage = ProgressiveStorage::new(self.budget.clone(), total, piece_size, files)?;

        if let Some(state) = &self.state {
            *state
                .lock()
                .map_err(|_| anyhow::anyhow!("storage state poisoned"))? = Some(storage.data()?);
        }

        Ok(storage)
    }
}

impl librqbit::storage::StorageFactory for ProgressiveStorageFactory {
    type Storage = ProgressiveStorage;

    fn create(
        &self,
        _: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        anyhow::ensure!(
            metadata.file_infos.len() <= self.max_files,
            "file count exceeds configured limit"
        );

        let entries = metadata
            .file_infos
            .iter()
            .map(|file| {
                file.relative_filename
                    .to_str()
                    .map(|path| (path, file.len))
                    .ok_or_else(|| anyhow::anyhow!("torrent path is not valid UTF-8"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;

        self.create_from_layout(
            metadata.lengths().total_length(),
            u64::from(metadata.info.info().piece_length),
            entries,
        )
    }

    fn clone_box(&self) -> librqbit::storage::BoxStorageFactory {
        use librqbit::storage::StorageFactoryExt;

        self.clone().boxed()
    }
}

#[cfg(test)]
mod factory_tests {
    use super::*;
    use librqbit::storage::{StorageFactory, StorageFactoryExt};

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    fn factory() -> ProgressiveStorageFactory {
        ProgressiveStorageFactory::new(Budget::new("factory", 4 * MIB), 8, MIB).unwrap()
    }

    #[test]
    fn hundred_gib_torrent_requires_no_payload_allocation() {
        let storage = factory()
            .create_from_layout(100 * GIB, MIB, [("large.bin", 100 * GIB)])
            .unwrap();

        assert_eq!(storage.used_bytes().unwrap(), 0);

        storage.admit_piece(0).unwrap();

        assert_eq!(storage.used_bytes().unwrap(), MIB);
    }

    #[test]
    fn distant_piece_requires_only_its_own_capacity() {
        let storage = factory()
            .create_from_layout(100 * GIB, MIB, [("large.bin", 100 * GIB)])
            .unwrap();

        storage.admit_piece(102_399).unwrap();

        assert_eq!(storage.used_bytes().unwrap(), MIB);

        storage.pwrite_all(0, 100 * GIB - 1, &[42]).unwrap();

        let mut output = [0];

        storage.pread_exact(0, 100 * GIB - 1, &mut output).unwrap();

        assert_eq!(output, [42]);
    }

    #[test]
    fn multiple_files_receive_contiguous_offsets() {
        let storage = factory()
            .create_from_layout(
                12,
                4,
                [("first.bin", 3), ("nested/second.bin", 5), ("third.bin", 4)],
            )
            .unwrap();

        let data = storage.data().unwrap();

        assert_eq!(data.files[0].offset, 0);
        assert_eq!(data.files[1].offset, 3);
        assert_eq!(data.files[2].offset, 8);
    }

    #[test]
    fn rejects_file_count_above_limit() {
        let factory = factory();

        assert!(
            factory
                .create_from_layout(9, 4, (0..9).map(|_| ("file.bin", 1)),)
                .is_err()
        );
    }

    #[test]
    fn rejects_oversized_piece_length() {
        assert!(
            factory()
                .create_from_layout(2 * MIB, 2 * MIB, [("file.bin", 2 * MIB)],)
                .is_err()
        );
    }

    #[test]
    fn rejects_zero_piece_length() {
        assert!(
            factory()
                .create_from_layout(4, 0, [("file.bin", 4)],)
                .is_err()
        );
    }

    #[test]
    fn rejects_unsafe_paths() {
        for path in [
            "../file.bin",
            "/absolute.bin",
            "C:/file.bin",
            "nested/../../file.bin",
            "nested//file.bin",
            "file.bin:stream",
        ] {
            assert!(
                factory().create_from_layout(4, 4, [(path, 4)],).is_err(),
                "accepted unsafe path: {path}"
            );
        }
    }

    #[test]
    fn rejects_inconsistent_total_length() {
        let factory = factory();

        assert!(
            factory
                .create_from_layout(10, 4, [("file.bin", 9)],)
                .is_err()
        );

        assert!(
            factory
                .create_from_layout(10, 4, [("file.bin", 11)],)
                .is_err()
        );
    }

    #[test]
    fn rejects_layout_overflow() {
        assert!(
            factory()
                .create_from_layout(u64::MAX, 4, [("first.bin", u64::MAX), ("second.bin", 1),],)
                .is_err()
        );
    }

    #[test]
    fn rejects_empty_file_list() {
        assert!(
            factory()
                .create_from_layout(0, 4, std::iter::empty::<(&str, u64)>(),)
                .is_err()
        );
    }

    #[test]
    fn rejects_invalid_factory_limits() {
        assert!(ProgressiveStorageFactory::new(Budget::new("invalid", 4), 0, 4,).is_err());

        assert!(ProgressiveStorageFactory::new(Budget::new("invalid", 4), 1, 0,).is_err());
    }

    #[test]
    fn cloned_factories_share_the_same_budget() {
        let budget = Budget::new("shared", 8);

        let factory = ProgressiveStorageFactory::new(budget.clone(), 8, 4).unwrap();

        let first = factory
            .create_from_layout(12, 4, [("first.bin", 12)])
            .unwrap();

        let second = factory
            .clone()
            .create_from_layout(12, 4, [("second.bin", 12)])
            .unwrap();

        first.admit_piece(0).unwrap();
        second.admit_piece(0).unwrap();

        assert_eq!(budget.used(), 8);
        assert!(second.admit_piece(1).is_err());

        drop(first);

        assert_eq!(budget.used(), 4);

        second.admit_piece(1).unwrap();

        assert_eq!(budget.used(), 8);

        drop(second);

        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn supports_librqbit_factory_boxing() {
        let factory = factory();

        let boxed = factory.clone().boxed();
        let cloned = boxed.clone_box();

        let expected = std::any::TypeId::of::<ProgressiveStorageFactory>();

        assert!(boxed.is_type_id(expected));
        assert!(cloned.is_type_id(expected));
    }
}
