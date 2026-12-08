//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::ValidPieceIndex;
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    pub started: Instant,
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    progressive_limit: Option<std::num::NonZeroUsize>,
    progressive_verifying: HashSet<ValidPieceIndex>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            progressive_limit: None,
            progressive_verifying: HashSet::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        for piece in self.progressive_verifying.drain() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    /// Restrict acquisition to active streaming priorities.
    ///
    /// The limit counts downloading and verifying pieces.
    /// Storage budgets are enforced separately.
    pub(crate) fn configure_progressive_scheduling(&mut self, limit: std::num::NonZeroUsize) {
        self.progressive_limit = Some(limit);
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Try to reserve a piece from the queue (priority pieces first)
    /// 3. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.

    #[allow(dead_code)]
    pub fn acquire_piece<I, P, S>(&mut self, req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        match self.acquire_piece_with_admission(req, |_| Ok(true)) {
            Ok(result) => result,
            Err(error) => {
                tracing::error!(
                    %error,
                    "unexpected unconditional admission failure"
                );
                AcquireResult::NoneAvailable
            }
        }
    }

    /// Acquire a piece after reserving its storage capacity.
    ///
    /// Admission is evaluated only for eligible progressive pieces.
    /// Temporary capacity exhaustion leaves the piece unreserved.
    /// Storage errors are propagated without changing piece ownership.
    pub(crate) fn acquire_piece_with_admission<I, P, S, A>(
        &mut self,
        mut req: AcquireRequest<I, P, S>,
        mut admit: A,
    ) -> anyhow::Result<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
        A: FnMut(ValidPieceIndex) -> anyhow::Result<bool>,
    {
        if let Some(limit) = self.progressive_limit {
            if self
                .inflight
                .len()
                .saturating_add(self.progressive_verifying.len())
                >= limit.get()
            {
                return Ok(AcquireResult::NoneAvailable);
            }

            for piece in &mut req.priority_pieces {
                if !self.chunks.is_piece_have(piece)
                    && !self.inflight.contains_key(&piece)
                    && !self.progressive_verifying.contains(&piece)
                    && (req.peer_has_piece)(piece)
                {
                    if !admit(piece)? {
                        return Ok(AcquireResult::NoneAvailable);
                    }

                    return Ok(self.reserve_piece(piece, req.peer));
                }
            }

            return Ok(AcquireResult::NoneAvailable);
        }

        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return Ok(result);
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        for piece in &mut req.priority_pieces {
            if !self.chunks.is_piece_have(piece)
                && !self.inflight.contains_key(&piece)
                && (req.peer_has_piece)(piece)
            {
                return Ok(self.reserve_piece(piece, req.peer));
            }
        }

        // Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight)
        let queued: Vec<_> = self
            .chunks
            .iter_queued_pieces(req.file_priorities, req.file_infos)
            .collect();

        for piece in queued {
            if (req.peer_has_piece)(piece) {
                return Ok(self.reserve_piece(piece, req.peer));
            }
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return Ok(result);
        }

        Ok(AcquireResult::NoneAvailable)
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                started: Instant::now(),
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer)
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        info.peer = req.peer;
        info.started = Instant::now();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        let inflight = self.inflight.remove(&piece)?;

        if self.progressive_limit.is_some() {
            self.progressive_verifying.insert(piece);
        }

        Some(inflight.started.elapsed())
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        if self.progressive_limit.is_some() {
            self.progressive_verifying.remove(&piece);
        }

        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        if self.progressive_limit.is_some() {
            self.progressive_verifying.remove(&piece);
        }

        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    pub(crate) fn progressive_scheduling_enabled(&self) -> bool {
        self.progressive_limit.is_some()
    }

    /// Returns whether a verified piece is eligible for eviction.
    ///
    /// The caller must hold the exclusive torrent state lock and
    /// synchronize physical storage access.
    pub(crate) fn can_evict_verified_piece(&self, piece: ValidPieceIndex) -> bool {
        self.progressive_scheduling_enabled()
            && !self.inflight.contains_key(&piece)
            && !self.progressive_verifying.contains(&piece)
            && self.chunks.is_piece_have(piece)
    }

    /// Evicts storage before invalidating verified availability.
    ///
    /// A failed storage operation leaves logical availability unchanged.
    /// The caller is responsible for synchronizing readers and writers.
    pub(crate) fn evict_verified_piece_with<F>(
        &mut self,
        piece: ValidPieceIndex,
        file_infos: &FileInfos,
        evict_storage: F,
    ) -> anyhow::Result<bool>
    where
        F: FnOnce() -> anyhow::Result<()>,
    {
        if !self.can_evict_verified_piece(piece) {
            return Ok(false);
        }

        evict_storage()?;

        Ok(self.chunks.invalidate_verified_piece(piece, file_infos))
    }

    /// Return the pieces currently owned by a peer.
    ///
    /// Verifying and completed pieces are not included.
    pub(crate) fn pieces_owned_by(&self, peer: PeerHandle) -> Vec<ValidPieceIndex> {
        self.inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(piece, _)| *piece)
            .collect()
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED.
    /// Returns the number of pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release = self.pieces_owned_by(peer);

        let count = pieces_to_release.len();
        for piece in pieces_to_release {
            self.inflight.remove(&piece);
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        count
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    pub(super) fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    fn progressive_tracker_v2(limit: usize) -> PieceTracker {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(8));

        tracker.configure_progressive_scheduling(std::num::NonZeroUsize::new(limit).unwrap());

        tracker
    }

    fn acquire_progressive_v2(tracker: &mut PieceTracker, priorities: &[u32]) -> AcquireResult {
        let files = make_test_file_infos(8);
        let file_priorities = make_default_file_priorities(&files);

        let pieces: Vec<_> = priorities
            .iter()
            .map(|id| {
                tracker
                    .chunks()
                    .get_lengths()
                    .validate_piece_index(*id)
                    .unwrap()
            })
            .collect();

        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: pieces.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        })
    }

    fn acquire_with_admission<A>(
        tracker: &mut PieceTracker,
        priorities: &[u32],
        peer_has: bool,
        admit: A,
    ) -> anyhow::Result<AcquireResult>
    where
        A: FnMut(ValidPieceIndex) -> anyhow::Result<bool>,
    {
        let files = make_test_file_infos(8);
        let file_priorities = make_default_file_priorities(&files);

        let pieces: Vec<_> = priorities
            .iter()
            .map(|id| {
                tracker
                    .chunks()
                    .get_lengths()
                    .validate_piece_index(*id)
                    .unwrap()
            })
            .collect();

        tracker.acquire_piece_with_admission(
            AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                priority_pieces: pieces.into_iter(),
                file_priorities: &file_priorities,
                file_infos: &files,
                peer_has_piece: |_| peer_has,
                can_steal: |_| true,
            },
            admit,
        )
    }

    #[test]
    fn scheduler_admission_reserves_after_approval() {
        let mut tracker = progressive_tracker_v2(2);
        let mut calls = Vec::new();

        let result = acquire_with_admission(&mut tracker, &[3], true, |piece| {
            calls.push(piece.get());
            Ok(true)
        })
        .unwrap();

        assert!(matches!(
            result,
            AcquireResult::Reserved(p) if p.get() == 3
        ));

        assert_eq!(calls, vec![3]);
        assert_eq!(tracker.inflight_count(), 1);
    }

    #[test]
    fn scheduler_admission_capacity_denial_preserves_state() {
        let mut tracker = progressive_tracker_v2(2);

        let result = acquire_with_admission(&mut tracker, &[0, 1], true, |_| Ok(false)).unwrap();

        assert!(matches!(result, AcquireResult::NoneAvailable));

        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn scheduler_admission_retries_after_capacity_returns() {
        let mut tracker = progressive_tracker_v2(2);

        let result = acquire_with_admission(&mut tracker, &[0], true, |_| Ok(false)).unwrap();

        assert!(matches!(result, AcquireResult::NoneAvailable));

        let result = acquire_with_admission(&mut tracker, &[0], true, |_| Ok(true)).unwrap();

        assert!(matches!(
            result,
            AcquireResult::Reserved(p) if p.get() == 0
        ));
    }

    #[test]
    fn scheduler_admission_error_preserves_ownership() {
        let mut tracker = progressive_tracker_v2(2);

        let result = acquire_with_admission(&mut tracker, &[0], true, |_| {
            anyhow::bail!("injected admission error")
        });

        assert!(result.is_err());
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn scheduler_admission_skips_unavailable_peer_pieces() {
        let mut tracker = progressive_tracker_v2(2);

        let result = acquire_with_admission(&mut tracker, &[0], false, |_| {
            panic!("unavailable piece must not be admitted")
        })
        .unwrap();

        assert!(matches!(result, AcquireResult::NoneAvailable));
    }

    #[test]
    fn scheduler_admission_skips_existing_inflight_pieces() {
        let mut tracker = progressive_tracker_v2(2);

        acquire_with_admission(&mut tracker, &[0], true, |_| Ok(true)).unwrap();

        let result = acquire_with_admission(&mut tracker, &[0], true, |_| {
            panic!("inflight piece must not be admitted twice")
        })
        .unwrap();

        assert!(matches!(result, AcquireResult::NoneAvailable));
    }

    #[test]
    fn scheduler_admission_respects_inflight_limit() {
        let mut tracker = progressive_tracker_v2(1);

        acquire_with_admission(&mut tracker, &[0], true, |_| Ok(true)).unwrap();

        let result = acquire_with_admission(&mut tracker, &[1], true, |_| {
            panic!("admission must respect inflight limit")
        })
        .unwrap();

        assert!(matches!(result, AcquireResult::NoneAvailable));
    }

    #[test]
    fn scheduler_admission_preserves_conventional_behavior() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(8));

        let result = acquire_with_admission(&mut tracker, &[0], true, |_| {
            panic!("conventional downloads bypass admission")
        })
        .unwrap();

        assert!(matches!(result, AcquireResult::Reserved(_)));
    }

    #[test]
    fn progressive_v2_disabled_by_default() {
        let tracker = PieceTracker::new(make_test_chunk_tracker(8));

        assert!(tracker.progressive_limit.is_none());
    }

    #[test]
    fn progressive_v2_no_background_download() {
        let mut tracker = progressive_tracker_v2(2);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[]),
            AcquireResult::NoneAvailable
        ));

        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn progressive_v2_reserves_requested_piece() {
        let mut tracker = progressive_tracker_v2(2);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[5]),
            AcquireResult::Reserved(p) if p.get() == 5
        ));
    }

    #[test]
    fn progressive_v2_limits_inflight() {
        let mut tracker = progressive_tracker_v2(2);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[0]),
            AcquireResult::Reserved(_)
        ));

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[1]),
            AcquireResult::Reserved(_)
        ));

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[2]),
            AcquireResult::NoneAvailable
        ));

        assert_eq!(tracker.inflight_count(), 2);
    }

    #[test]
    fn progressive_v2_prevents_inflight_duplicates() {
        let mut tracker = progressive_tracker_v2(2);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[3]),
            AcquireResult::Reserved(_)
        ));

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[3]),
            AcquireResult::NoneAvailable
        ));

        assert_eq!(tracker.inflight_count(), 1);
    }

    #[test]
    fn progressive_v2_releases_completed_download() {
        let mut tracker = progressive_tracker_v2(1);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();
        tracker.mark_piece_hash_ok(piece);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[1]),
            AcquireResult::Reserved(_)
        ));
    }

    #[test]
    fn progressive_v2_skips_verified_pieces() {
        let mut tracker = progressive_tracker_v2(2);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();
        tracker.mark_piece_hash_ok(piece);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[0, 1]),
            AcquireResult::Reserved(p) if p.get() == 1
        ));
    }

    #[test]
    fn progressive_disconnect_identifies_owned_pieces() {
        let mut tracker = progressive_tracker_v2(2);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        let owner = tracker.get_inflight(piece).unwrap().peer;

        assert_eq!(tracker.pieces_owned_by(owner), vec![piece]);
        assert!(tracker.get_inflight(piece).is_some());
    }

    #[test]
    fn progressive_disconnect_excludes_verifying_pieces() {
        let mut tracker = progressive_tracker_v2(2);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        let owner = tracker.get_inflight(piece).unwrap().peer;

        tracker.take_inflight(piece).unwrap();

        assert!(tracker.pieces_owned_by(owner).is_empty());
        assert!(tracker.progressive_verifying.contains(&piece));
    }

    #[test]
    fn progressive_disconnect_clears_released_ownership() {
        let mut tracker = progressive_tracker_v2(2);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        let owner = tracker.get_inflight(piece).unwrap().peer;

        assert_eq!(tracker.release_pieces_owned_by(owner), 1);
        assert!(tracker.pieces_owned_by(owner).is_empty());
        assert_eq!(tracker.release_pieces_owned_by(owner), 0);
    }

    #[test]
    fn progressive_v2_recovers_after_peer_disconnect() {
        let mut tracker = progressive_tracker_v2(1);

        let piece = match acquire_progressive_v2(&mut tracker, &[4]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        let owner = tracker.get_inflight(piece).unwrap().peer;

        tracker.release_pieces_owned_by(owner);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[4]),
            AcquireResult::Reserved(p) if p == piece
        ));
    }

    #[test]
    fn progressive_verification_prevents_duplicate_requests() {
        let mut tracker = progressive_tracker_v2(2);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();

        assert!(tracker.progressive_verifying.contains(&piece));

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[0]),
            AcquireResult::NoneAvailable
        ));

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[1]),
            AcquireResult::Reserved(_)
        ));
    }

    #[test]
    fn progressive_verification_consumes_scheduling_capacity() {
        let mut tracker = progressive_tracker_v2(1);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();

        assert_eq!(tracker.inflight_count(), 0);
        assert_eq!(tracker.progressive_verifying.len(), 1);

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[1]),
            AcquireResult::NoneAvailable
        ));
    }

    #[test]
    fn progressive_verification_success_releases_capacity() {
        let mut tracker = progressive_tracker_v2(1);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();
        tracker.mark_piece_hash_ok(piece);

        assert!(tracker.progressive_verifying.is_empty());

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[0]),
            AcquireResult::NoneAvailable
        ));

        assert!(matches!(
            acquire_progressive_v2(&mut tracker, &[1]),
            AcquireResult::Reserved(_)
        ));
    }

    #[test]
    fn progressive_verification_failure_allows_retry() {
        let mut tracker = progressive_tracker_v2(1);

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();
        tracker.mark_piece_hash_failed(piece);

        assert!(tracker.progressive_verifying.is_empty());

        match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(retried) => {
                assert_eq!(retried, piece);
            }
            result => panic!("Unexpected result: {result:?}"),
        }
    }

    #[test]
    fn conventional_download_does_not_track_progressive_verification() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(8));

        let piece = match acquire_progressive_v2(&mut tracker, &[0]) {
            AcquireResult::Reserved(piece) => piece,
            result => panic!("Unexpected result: {result:?}"),
        };

        tracker.take_inflight(piece).unwrap();

        assert!(tracker.progressive_verifying.is_empty());
        assert!(!tracker.progressive_scheduling_enabled());

        tracker.mark_piece_hash_ok(piece);

        assert!(tracker.progressive_verifying.is_empty());
    }

    #[test]
    fn progressive_verification_starts_empty() {
        let tracker = PieceTracker::new(make_test_chunk_tracker(8));
        assert!(tracker.progressive_verifying.is_empty());
    }

    #[test]
    fn progressive_verification_configuration_preserves_empty_state() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(8));

        tracker.configure_progressive_scheduling(std::num::NonZeroUsize::new(2).unwrap());

        assert!(tracker.progressive_scheduling_enabled());
        assert!(tracker.progressive_verifying.is_empty());
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }
}

#[cfg(test)]
mod progressive_eviction_transaction_tests {
    use super::*;
    use crate::{bitv::BitV, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::cell::Cell;

    fn fixture(progressive: bool) -> (PieceTracker, ValidPieceIndex) {
        let lengths = Lengths::new(512 * 1024, 256 * 1024).unwrap();

        let mut have =
            BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into_boxed_slice());

        have.set(0, true);

        let mut selected =
            BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into_boxed_slice());

        selected.set(0, true);
        selected.set(1, true);

        let chunks =
            ChunkTracker::new(have.into_dyn(), selected, lengths, &Default::default()).unwrap();

        let mut tracker = PieceTracker::new(chunks);

        if progressive {
            tracker.configure_progressive_scheduling(std::num::NonZeroUsize::new(4).unwrap());
        }

        (tracker, lengths.validate_piece_index(0).unwrap())
    }

    #[test]
    fn conventional_mode_rejects_eviction() {
        let (mut tracker, piece) = fixture(false);
        let called = Cell::new(false);

        let result = tracker
            .evict_verified_piece_with(piece, &Default::default(), || {
                called.set(true);
                Ok(())
            })
            .unwrap();

        assert!(!result);
        assert!(!called.get());
        assert!(tracker.chunks.is_piece_have(piece));
    }

    #[test]
    fn successful_storage_eviction_invalidates_availability() {
        let (mut tracker, piece) = fixture(true);
        let called = Cell::new(false);

        assert!(
            tracker
                .evict_verified_piece_with(piece, &Default::default(), || {
                    called.set(true);
                    Ok(())
                },)
                .unwrap()
        );

        assert!(called.get());
        assert!(!tracker.chunks.is_piece_have(piece));
        assert_eq!(tracker.chunks.get_hns().have_bytes, 0);
    }

    #[test]
    fn storage_failure_preserves_verified_availability() {
        let (mut tracker, piece) = fixture(true);
        let previous = *tracker.chunks.get_hns();

        let result = tracker.evict_verified_piece_with(piece, &Default::default(), || {
            anyhow::bail!("injected eviction failure")
        });

        assert!(result.is_err());
        assert!(tracker.chunks.is_piece_have(piece));
        assert_eq!(*tracker.chunks.get_hns(), previous);
    }

    #[test]
    fn repeated_eviction_does_not_touch_storage_again() {
        let (mut tracker, piece) = fixture(true);

        assert!(
            tracker
                .evict_verified_piece_with(piece, &Default::default(), || Ok(()),)
                .unwrap()
        );

        assert!(
            !tracker
                .evict_verified_piece_with(piece, &Default::default(), || anyhow::bail!(
                    "storage must not be called"
                ),)
                .unwrap()
        );
    }

    #[test]
    fn verifying_piece_is_protected() {
        let (mut tracker, piece) = fixture(true);

        tracker.progressive_verifying.insert(piece);

        assert!(
            !tracker
                .evict_verified_piece_with(piece, &Default::default(), || anyhow::bail!(
                    "storage must not be called"
                ),)
                .unwrap()
        );

        assert!(tracker.chunks.is_piece_have(piece));
    }

    #[test]
    fn inflight_piece_is_protected() {
        let (mut tracker, piece) = fixture(true);

        tracker.inflight.insert(
            piece,
            InflightPiece {
                peer: super::tests::peer(1),
                started: Instant::now(),
            },
        );

        assert!(
            !tracker
                .evict_verified_piece_with(piece, &Default::default(), || anyhow::bail!(
                    "storage must not be called"
                ),)
                .unwrap()
        );

        assert!(tracker.chunks.is_piece_have(piece));
    }
}
