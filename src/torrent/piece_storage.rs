//! Capacity-limited storage for partial and verified torrent pieces.

use crate::core::{Budget, Error, Reservation};
use std::collections::BTreeMap;
use std::sync::Mutex;

struct Piece {
    bytes: Vec<u8>,
    verified: bool,
    _reservation: Reservation,
}

pub(crate) struct PieceStorage {
    budget: Budget,
    total: u64,
    piece_size: u64,
    pieces: Mutex<BTreeMap<u32, Piece>>,
}

impl PieceStorage {
    pub(crate) fn new(budget: Budget, total: u64, piece_size: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(total > 0, "empty torrent");
        anyhow::ensure!(piece_size > 0, "invalid piece size");
        anyhow::ensure!(
            total.div_ceil(piece_size) <= u64::from(u32::MAX),
            "too many pieces"
        );

        anyhow::ensure!(
            piece_size.min(total) <= budget.limit(),
            "piece exceeds storage capacity"
        );

        Ok(Self {
            budget,
            total,
            piece_size,
            pieces: Mutex::new(BTreeMap::new()),
        })
    }

    fn piece_length(&self, id: u32) -> anyhow::Result<usize> {
        let start = u64::from(id)
            .checked_mul(self.piece_size)
            .ok_or_else(|| anyhow::anyhow!("piece offset overflow"))?;

        anyhow::ensure!(start < self.total, "invalid piece");

        Ok(usize::try_from(self.piece_size.min(self.total - start))?)
    }

    #[cfg(test)]
    pub(crate) fn admit(&self, id: u32) -> anyhow::Result<()> {
        anyhow::ensure!(self.try_admit(id)?, "piece storage capacity exhausted");

        Ok(())
    }

    pub(crate) fn try_admit(&self, id: u32) -> anyhow::Result<bool> {
        let length = self.piece_length(id)?;

        let mut pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        if pieces.contains_key(&id) {
            return Ok(true);
        }

        let reservation = match self.budget.reserve(length as u64) {
            Ok(reservation) => reservation,
            Err(Error::Exhausted(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };

        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length)?;
        bytes.resize(length, 0);

        pieces.insert(
            id,
            Piece {
                bytes,
                verified: false,
                _reservation: reservation,
            },
        );

        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn write(&self, id: u32, offset: usize, input: &[u8]) -> anyhow::Result<()> {
        let mut pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        let piece = pieces
            .get_mut(&id)
            .ok_or_else(|| anyhow::anyhow!("piece not admitted"))?;

        anyhow::ensure!(!piece.verified, "verified piece is immutable");

        let end = offset
            .checked_add(input.len())
            .ok_or_else(|| anyhow::anyhow!("offset overflow"))?;

        piece
            .bytes
            .get_mut(offset..end)
            .ok_or_else(|| anyhow::anyhow!("write out of bounds"))?
            .copy_from_slice(input);

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn read(
        &self,
        id: u32,
        offset: usize,
        output: &mut [u8],
        require_verified: bool,
    ) -> anyhow::Result<()> {
        let pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        let piece = pieces
            .get(&id)
            .ok_or_else(|| anyhow::anyhow!("piece not admitted"))?;

        anyhow::ensure!(!require_verified || piece.verified, "piece not verified");

        let end = offset
            .checked_add(output.len())
            .ok_or_else(|| anyhow::anyhow!("offset overflow"))?;

        output.copy_from_slice(
            piece
                .bytes
                .get(offset..end)
                .ok_or_else(|| anyhow::anyhow!("read out of bounds"))?,
        );

        Ok(())
    }

    // Only the transport may call this after hash verification.
    pub(crate) fn mark_verified(&self, id: u32) -> anyhow::Result<()> {
        let mut pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        pieces
            .get_mut(&id)
            .ok_or_else(|| anyhow::anyhow!("piece not admitted"))?
            .verified = true;

        Ok(())
    }

    // The caller must synchronize this operation with transport state.
    pub(crate) fn evict_verified(&self, id: u32) -> anyhow::Result<bool> {
        let mut pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        match pieces.get(&id) {
            None => Ok(false),
            Some(piece) if !piece.verified => {
                anyhow::bail!("cannot evict an unverified piece")
            }
            Some(_) => Ok(pieces.remove(&id).is_some()),
        }
    }

    pub(crate) fn discard_unverified(&self, id: u32) -> anyhow::Result<bool> {
        let mut pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        match pieces.get(&id) {
            None => Ok(false),
            Some(piece) if piece.verified => {
                anyhow::bail!("cannot discard a verified piece")
            }
            Some(_) => Ok(pieces.remove(&id).is_some()),
        }
    }

    fn validate_range(&self, offset: u64, length: usize) -> anyhow::Result<u64> {
        let end = offset
            .checked_add(u64::try_from(length)?)
            .ok_or_else(|| anyhow::anyhow!("range overflow"))?;

        anyhow::ensure!(end <= self.total, "range exceeds torrent length");

        Ok(end)
    }

    fn validate_access(
        &self,
        pieces: &BTreeMap<u32, Piece>,
        offset: u64,
        end: u64,
        require_verified: bool,
        writing: bool,
    ) -> anyhow::Result<()> {
        if offset == end {
            return Ok(());
        }

        let first = u32::try_from(offset / self.piece_size)?;
        let last = u32::try_from((end - 1) / self.piece_size)?;

        for id in first..=last {
            let piece = pieces
                .get(&id)
                .ok_or_else(|| anyhow::anyhow!("piece not admitted"))?;

            anyhow::ensure!(!require_verified || piece.verified, "piece not verified");

            anyhow::ensure!(!writing || !piece.verified, "verified piece is immutable");
        }

        Ok(())
    }

    pub(crate) fn read_at(
        &self,
        offset: u64,
        output: &mut [u8],
        require_verified: bool,
    ) -> anyhow::Result<()> {
        let end = self.validate_range(offset, output.len())?;

        let pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        self.validate_access(&pieces, offset, end, require_verified, false)?;

        let mut position = offset;
        let mut copied = 0;

        while position < end {
            let id = u32::try_from(position / self.piece_size)?;
            let local = usize::try_from(position % self.piece_size)?;

            let piece = pieces
                .get(&id)
                .ok_or_else(|| anyhow::anyhow!("piece not admitted"))?;

            let count = (piece.bytes.len() - local).min(output.len() - copied);

            output[copied..copied + count].copy_from_slice(&piece.bytes[local..local + count]);

            position += count as u64;
            copied += count;
        }

        Ok(())
    }

    pub(crate) fn write_at(&self, offset: u64, input: &[u8]) -> anyhow::Result<()> {
        let end = self.validate_range(offset, input.len())?;

        let mut pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        self.validate_access(&pieces, offset, end, false, true)?;

        let mut position = offset;
        let mut copied = 0;

        while position < end {
            let id = u32::try_from(position / self.piece_size)?;
            let local = usize::try_from(position % self.piece_size)?;

            let piece = pieces
                .get_mut(&id)
                .ok_or_else(|| anyhow::anyhow!("piece not admitted"))?;

            let count = (piece.bytes.len() - local).min(input.len() - copied);

            piece.bytes[local..local + count].copy_from_slice(&input[copied..copied + count]);

            position += count as u64;
            copied += count;
        }

        Ok(())
    }

    pub(crate) fn contiguous(&self, start: u64, end: u64) -> anyhow::Result<u64> {
        anyhow::ensure!(
            start <= end && end <= self.total,
            "invalid contiguous range"
        );

        let pieces = self
            .pieces
            .lock()
            .map_err(|_| anyhow::anyhow!("storage poisoned"))?;

        let mut position = start;

        while position < end {
            let id = u32::try_from(position / self.piece_size)?;

            let Some(piece) = pieces.get(&id) else {
                break;
            };

            if !piece.verified {
                break;
            }

            let local = position % self.piece_size;
            let available = piece.bytes.len() as u64 - local;

            position += available.min(end - position);
        }

        Ok(position - start)
    }

    #[cfg(test)]
    pub(crate) fn used_bytes(&self) -> u64 {
        self.budget.used()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;
    const PIECE: u64 = 256 * 1024;
    const TOTAL: u64 = 100 * 1024 * MIB;

    fn storage() -> PieceStorage {
        PieceStorage::new(Budget::new("progressive storage", MIB), TOTAL, PIECE).unwrap()
    }

    #[test]
    fn large_torrent_does_not_allocate_payload_at_creation() {
        assert_eq!(storage().used_bytes(), 0);
    }

    #[test]
    fn admission_reserves_only_requested_piece() {
        let storage = storage();
        storage.admit(0).unwrap();
        assert_eq!(storage.used_bytes(), PIECE);
    }

    #[test]
    fn duplicate_admission_does_not_allocate_again() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.admit(0).unwrap();
        assert_eq!(storage.used_bytes(), PIECE);
    }

    #[test]
    fn capacity_is_enforced_before_allocation() {
        let storage = storage();

        for id in 0..4 {
            storage.admit(id).unwrap();
        }

        assert!(storage.admit(4).is_err());
        assert_eq!(storage.used_bytes(), MIB);
    }

    #[test]
    fn partial_writes_are_available_for_hash_verification() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.write(0, 10, &[1, 2, 3]).unwrap();
        storage.write(0, 13, &[4, 5]).unwrap();

        let mut output = [0; 5];
        storage.read(0, 10, &mut output, false).unwrap();

        assert_eq!(output, [1, 2, 3, 4, 5]);
    }

    #[test]
    fn unverified_data_cannot_be_delivered() {
        let storage = storage();
        storage.admit(0).unwrap();

        assert!(storage.read(0, 0, &mut [0; 1], true).is_err());
    }

    #[test]
    fn verified_data_can_be_delivered() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.write(0, 0, &[42]).unwrap();
        storage.mark_verified(0).unwrap();

        let mut output = [0];
        storage.read(0, 0, &mut output, true).unwrap();

        assert_eq!(output, [42]);
    }

    #[test]
    fn verified_pieces_cannot_be_overwritten() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.mark_verified(0).unwrap();

        assert!(storage.write(0, 0, &[42]).is_err());
    }

    #[test]
    fn eviction_releases_reserved_capacity() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.mark_verified(0).unwrap();

        assert!(storage.evict_verified(0).unwrap());
        assert_eq!(storage.used_bytes(), 0);
        assert!(!storage.evict_verified(0).unwrap());
    }

    #[test]
    fn unverified_piece_cannot_be_evicted() {
        let storage = storage();
        storage.admit(0).unwrap();

        assert!(storage.evict_verified(0).is_err());
        assert_eq!(storage.used_bytes(), PIECE);
    }

    #[test]
    fn failed_piece_can_release_capacity_and_retry() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.write(0, 0, &[99]).unwrap();

        assert!(storage.discard_unverified(0).unwrap());
        assert_eq!(storage.used_bytes(), 0);

        storage.admit(0).unwrap();
        let mut output = [99];
        storage.read(0, 0, &mut output, false).unwrap();

        assert_eq!(output, [0]);
    }

    #[test]
    fn verified_piece_cannot_be_discarded_as_failed() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.mark_verified(0).unwrap();

        assert!(storage.discard_unverified(0).is_err());
    }

    #[test]
    fn evicted_piece_can_be_admitted_again() {
        let storage = storage();
        storage.admit(0).unwrap();
        storage.mark_verified(0).unwrap();
        storage.evict_verified(0).unwrap();

        storage.admit(0).unwrap();
        storage.write(0, 0, &[42]).unwrap();
        storage.mark_verified(0).unwrap();

        let mut output = [0];
        storage.read(0, 0, &mut output, true).unwrap();

        assert_eq!(output, [42]);
    }

    #[test]
    fn distant_piece_does_not_allocate_intermediate_pieces() {
        let storage = storage();
        let last = (TOTAL / PIECE - 1) as u32;

        storage.admit(last).unwrap();
        assert_eq!(storage.used_bytes(), PIECE);
    }

    #[test]
    fn final_piece_uses_its_actual_length() {
        let storage = PieceStorage::new(Budget::new("test", MIB), PIECE + 17, PIECE).unwrap();

        storage.admit(1).unwrap();

        assert_eq!(storage.used_bytes(), 17);
        assert!(storage.admit(2).is_err());
    }

    #[test]
    fn out_of_bounds_access_is_rejected() {
        let storage = storage();
        storage.admit(0).unwrap();

        assert!(storage.write(0, PIECE as usize, &[1]).is_err());
        assert!(storage.read(0, usize::MAX, &mut [0; 2], false).is_err());
    }

    #[test]
    fn concurrent_admission_respects_capacity() {
        let storage = std::sync::Arc::new(storage());

        let workers: Vec<_> = (0..16)
            .map(|id| {
                let storage = storage.clone();
                std::thread::spawn(move || storage.admit(id).is_ok())
            })
            .collect();

        let admitted = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|success| *success)
            .count();

        assert_eq!(admitted, 4);
        assert_eq!(storage.used_bytes(), MIB);
    }

    #[test]
    fn dropping_storage_releases_all_reservations() {
        let budget = Budget::new("test", MIB);

        {
            let storage = PieceStorage::new(budget.clone(), TOTAL, PIECE).unwrap();

            storage.admit(0).unwrap();
            storage.admit(1).unwrap();

            assert_eq!(budget.used(), PIECE * 2);
        }

        assert_eq!(budget.used(), 0);
    }
}

#[cfg(test)]
mod absolute_offset_tests {
    use super::*;

    const PIECE: u64 = 256 * 1024;
    const CAPACITY: u64 = PIECE * 4;
    const TOTAL: u64 = PIECE * 100 + 17;

    fn storage() -> PieceStorage {
        PieceStorage::new(Budget::new("absolute offsets", CAPACITY), TOTAL, PIECE).unwrap()
    }

    #[test]
    fn writes_and_reads_absolute_offsets() {
        let storage = storage();
        storage.admit(10).unwrap();

        let offset = PIECE * 10 + 15;

        storage.write_at(offset, &[1, 2, 3]).unwrap();

        let mut output = [0; 3];

        storage.read_at(offset, &mut output, false).unwrap();

        assert_eq!(output, [1, 2, 3]);
        assert_eq!(storage.used_bytes(), PIECE);
    }

    #[test]
    fn writes_across_two_pieces() {
        let storage = storage();

        storage.admit(0).unwrap();
        storage.admit(1).unwrap();

        storage.write_at(PIECE - 2, &[1, 2, 3, 4]).unwrap();

        let mut left = [0; 2];
        let mut right = [0; 2];

        storage
            .read(0, PIECE as usize - 2, &mut left, false)
            .unwrap();

        storage.read(1, 0, &mut right, false).unwrap();

        assert_eq!(left, [1, 2]);
        assert_eq!(right, [3, 4]);
    }

    #[test]
    fn reads_across_verified_pieces() {
        let storage = storage();

        storage.admit(0).unwrap();
        storage.admit(1).unwrap();

        storage.write_at(PIECE - 2, &[1, 2, 3, 4]).unwrap();

        storage.mark_verified(0).unwrap();
        storage.mark_verified(1).unwrap();

        let mut output = [0; 4];

        storage.read_at(PIECE - 2, &mut output, true).unwrap();

        assert_eq!(output, [1, 2, 3, 4]);
    }

    #[test]
    fn missing_piece_does_not_allow_partial_write() {
        let storage = storage();
        storage.admit(0).unwrap();

        assert!(storage.write_at(PIECE - 2, &[1, 2, 3, 4]).is_err());

        let mut output = [99; 2];

        storage.read_at(PIECE - 2, &mut output, false).unwrap();

        assert_eq!(output, [0, 0]);
    }

    #[test]
    fn missing_piece_does_not_modify_read_buffer() {
        let storage = storage();
        storage.admit(0).unwrap();

        storage.write_at(PIECE - 2, &[1, 2]).unwrap();

        let mut output = [99; 4];

        assert!(storage.read_at(PIECE - 2, &mut output, false).is_err());

        assert_eq!(output, [99; 4]);
    }

    #[test]
    fn unverified_piece_does_not_modify_read_buffer() {
        let storage = storage();

        storage.admit(0).unwrap();
        storage.admit(1).unwrap();

        storage.mark_verified(0).unwrap();

        let mut output = [99; 4];

        assert!(storage.read_at(PIECE - 2, &mut output, true).is_err());

        assert_eq!(output, [99; 4]);
    }

    #[test]
    fn verified_piece_prevents_entire_write() {
        let storage = storage();

        storage.admit(0).unwrap();
        storage.admit(1).unwrap();

        storage.mark_verified(1).unwrap();

        assert!(storage.write_at(PIECE - 2, &[1, 2, 3, 4]).is_err());

        let mut output = [99; 2];

        storage.read_at(PIECE - 2, &mut output, false).unwrap();

        assert_eq!(output, [0; 2]);
    }

    #[test]
    fn supports_ranges_spanning_three_pieces() {
        let storage = storage();

        for id in 0..3 {
            storage.admit(id).unwrap();
        }

        let input = vec![42; PIECE as usize + 2];

        storage.write_at(PIECE - 1, &input).unwrap();

        let mut output = vec![0; input.len()];

        storage.read_at(PIECE - 1, &mut output, false).unwrap();

        assert_eq!(output, input);
        assert_eq!(storage.used_bytes(), PIECE * 3);
    }

    #[test]
    fn final_piece_respects_actual_torrent_length() {
        let storage = storage();
        storage.admit(100).unwrap();

        storage.write_at(TOTAL - 1, &[42]).unwrap();

        let mut output = [0];

        storage.read_at(TOTAL - 1, &mut output, false).unwrap();

        assert_eq!(output, [42]);
        assert_eq!(storage.used_bytes(), 17);

        assert!(storage.write_at(TOTAL - 1, &[1, 2]).is_err());
    }

    #[test]
    fn empty_operations_at_eof_are_valid() {
        let storage = storage();

        storage.write_at(TOTAL, &[]).unwrap();
        storage.read_at(TOTAL, &mut [], true).unwrap();

        assert_eq!(storage.used_bytes(), 0);
    }

    #[test]
    fn invalid_and_overflowing_ranges_are_rejected() {
        let storage = storage();

        assert!(storage.write_at(TOTAL + 1, &[]).is_err());
        assert!(storage.write_at(u64::MAX, &[1]).is_err());

        assert!(storage.read_at(u64::MAX, &mut [0; 2], false).is_err());

        assert_eq!(storage.used_bytes(), 0);
    }

    #[test]
    fn evicted_ranges_can_be_restored() {
        let storage = storage();

        storage.admit(0).unwrap();
        storage.write_at(0, &[42]).unwrap();
        storage.mark_verified(0).unwrap();

        storage.evict_verified(0).unwrap();

        assert!(storage.read_at(0, &mut [0], true).is_err());

        storage.admit(0).unwrap();
        storage.write_at(0, &[42]).unwrap();
        storage.mark_verified(0).unwrap();

        let mut output = [0];

        storage.read_at(0, &mut output, true).unwrap();

        assert_eq!(output, [42]);
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    fn storage() -> PieceStorage {
        PieceStorage::new(Budget::new("admission", 8), 16, 4).unwrap()
    }

    #[test]
    fn admission_reports_available_capacity() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());
        assert_eq!(storage.used_bytes(), 4);
    }

    #[test]
    fn full_capacity_is_not_a_fatal_error() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());
        assert!(storage.try_admit(1).unwrap());

        assert!(!storage.try_admit(2).unwrap());
        assert_eq!(storage.used_bytes(), 8);
    }

    #[test]
    fn repeated_admission_is_idempotent_at_capacity() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());
        assert!(storage.try_admit(1).unwrap());

        assert!(storage.try_admit(0).unwrap());
        assert_eq!(storage.used_bytes(), 8);
    }

    #[test]
    fn invalid_piece_is_not_capacity_exhaustion() {
        let storage = storage();

        assert!(storage.try_admit(99).is_err());
        assert_eq!(storage.used_bytes(), 0);
    }

    #[test]
    fn discarded_piece_allows_new_admission() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());
        assert!(storage.try_admit(1).unwrap());
        assert!(!storage.try_admit(2).unwrap());

        assert!(storage.discard_unverified(0).unwrap());

        assert!(storage.try_admit(2).unwrap());
        assert_eq!(storage.used_bytes(), 8);
    }

    #[test]
    fn repeated_discard_is_safe() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());

        assert!(storage.discard_unverified(0).unwrap());
        assert!(!storage.discard_unverified(0).unwrap());

        assert_eq!(storage.used_bytes(), 0);
    }

    #[test]
    fn verified_piece_cannot_be_discarded_as_partial() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());

        storage.write(0, 0, &[1, 2, 3, 4]).unwrap();
        storage.mark_verified(0).unwrap();

        assert!(storage.discard_unverified(0).is_err());

        let mut output = [0; 4];

        storage.read(0, 0, &mut output, true).unwrap();

        assert_eq!(output, [1, 2, 3, 4]);
        assert_eq!(storage.used_bytes(), 4);
    }

    #[test]
    fn eviction_allows_new_admission() {
        let storage = storage();

        assert!(storage.try_admit(0).unwrap());
        assert!(storage.try_admit(1).unwrap());

        storage.mark_verified(0).unwrap();

        assert!(!storage.try_admit(2).unwrap());
        assert!(storage.evict_verified(0).unwrap());

        assert!(storage.try_admit(2).unwrap());
        assert_eq!(storage.used_bytes(), 8);
    }

    #[test]
    fn last_piece_reserves_only_its_actual_length() {
        let storage = PieceStorage::new(Budget::new("last piece", 4), 10, 4).unwrap();

        assert!(storage.try_admit(2).unwrap());
        assert_eq!(storage.used_bytes(), 2);
    }

    #[test]
    fn concurrent_admission_never_exceeds_shared_capacity() {
        use std::sync::{Arc, Barrier};

        let storage = Arc::new(storage());
        let barrier = Arc::new(Barrier::new(4));

        let workers: Vec<_> = (0..4)
            .map(|id| {
                let storage = storage.clone();
                let barrier = barrier.clone();

                std::thread::spawn(move || {
                    barrier.wait();
                    storage.try_admit(id).unwrap()
                })
            })
            .collect();

        let admitted = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|admitted| *admitted)
            .count();

        assert_eq!(admitted, 2);
        assert_eq!(storage.used_bytes(), 8);
    }

    #[test]
    fn shared_budget_coordinates_independent_storages() {
        let budget = Budget::new("shared admission", 4);

        let first = PieceStorage::new(budget.clone(), 8, 4).unwrap();

        let second = PieceStorage::new(budget.clone(), 8, 4).unwrap();

        assert!(first.try_admit(0).unwrap());
        assert!(!second.try_admit(0).unwrap());

        drop(first);

        assert!(second.try_admit(0).unwrap());
        assert_eq!(budget.used(), 4);

        drop(second);

        assert_eq!(budget.used(), 0);
    }
}

#[cfg(test)]
mod contiguous_tests {
    use super::*;

    #[test]
    fn contiguous_bytes_stop_at_missing_or_unverified_pieces() {
        let storage = PieceStorage::new(Budget::new("contiguous", 4096), 16384, 1024).unwrap();

        storage.admit(0).unwrap();
        storage.admit(1).unwrap();
        storage.admit(3).unwrap();

        storage.mark_verified(0).unwrap();
        storage.mark_verified(3).unwrap();

        assert_eq!(storage.contiguous(100, 8192).unwrap(), 924);

        storage.mark_verified(1).unwrap();

        assert_eq!(storage.contiguous(100, 8192).unwrap(), 1948);
        assert_eq!(storage.contiguous(2048, 8192).unwrap(), 0);
        assert_eq!(storage.contiguous(3072, 8192).unwrap(), 1024);

        storage.evict_verified(0).unwrap();

        assert_eq!(storage.contiguous(0, 8192).unwrap(), 0);
    }

    #[test]
    fn contiguous_bytes_respect_requested_boundaries() {
        let storage = PieceStorage::new(Budget::new("contiguous", 2048), 4096, 1024).unwrap();

        storage.admit(0).unwrap();
        storage.mark_verified(0).unwrap();

        assert_eq!(storage.contiguous(100, 200).unwrap(), 100);
        assert_eq!(storage.contiguous(4096, 4096).unwrap(), 0);
        assert!(storage.contiguous(0, 4097).is_err());
        assert!(storage.contiguous(100, 99).is_err());
    }
}
