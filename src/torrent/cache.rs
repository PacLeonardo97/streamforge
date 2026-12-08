//! Bounded cache for verified torrent pieces.
//!
//! Eviction affects this cache only. A torrent provider must independently
//! support fetching evicted pieces again before using this cache as storage.

use crate::core::{Budget, Error, Reservation, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

/// A verified piece identifier scoped to one torrent.
pub type PieceId = u32;

/// Observable logical cache usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Maximum admitted payload bytes.
    pub capacity_bytes: u64,
    /// Currently reserved payload bytes, including active leases.
    pub used_bytes: u64,
    /// Number of indexed pieces.
    pub pieces: usize,
    /// Number of successfully evicted pieces.
    pub evictions: u64,
}

struct Piece {
    bytes: Box<[u8]>,
    _reservation: Reservation,
}

/// An owned read lease preventing eviction while data is in use.
#[derive(Clone)]
pub struct PieceLease(Arc<Piece>);

impl PieceLease {
    /// Access the cached payload.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0.bytes
    }
}

struct Entry {
    piece: Arc<Piece>,
    touched: u64,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<PieceId, Entry>,
    clock: u64,
    evictions: u64,
}

/// Thread-safe LRU cache scoped to one torrent.
///
/// Only verified pieces may be inserted by the provider.
/// Payload accounting does not represent total process RSS.
pub struct PieceCache {
    budget: Budget,
    state: Mutex<State>,
    max_entries: usize,
}

impl PieceCache {
    /// Create an empty cache with byte and entry limits.
    pub fn new(max_bytes: u64, max_entries: usize) -> Result<Self> {
        if max_bytes == 0 || max_entries == 0 {
            return Err(Error::Invalid("cache limits must be positive".into()));
        }

        Ok(Self {
            budget: Budget::new("torrent piece cache", max_bytes),
            state: Mutex::new(State::default()),
            max_entries,
        })
    }

    /// Retrieve a piece and pin its payload until all leases are dropped.
    pub fn get(&self, id: PieceId) -> Result<Option<PieceLease>> {
        let mut state = self.state.lock().map_err(|_| Error::Task)?;

        state.clock = state.clock.saturating_add(1);
        let touched = state.clock;

        Ok(state.entries.get_mut(&id).map(|entry| {
            entry.touched = touched;
            PieceLease(entry.piece.clone())
        }))
    }

    /// Admit an already verified piece.
    ///
    /// Returns exhaustion if the piece cannot fit without evicting
    /// active leases. Verification remains the provider's responsibility.
    pub fn insert_verified(&self, id: PieceId, bytes: Box<[u8]>) -> Result<PieceLease> {
        let size =
            u64::try_from(bytes.len()).map_err(|_| Error::Exhausted("torrent piece cache"))?;

        if size == 0 {
            return Err(Error::Invalid("empty torrent piece".into()));
        }

        if size > self.budget.limit() {
            return Err(Error::Exhausted("torrent piece cache"));
        }

        let mut state = self.state.lock().map_err(|_| Error::Task)?;

        state.clock = state.clock.saturating_add(1);
        let touched = state.clock;

        if let Some(entry) = state.entries.get_mut(&id) {
            if entry.piece.bytes.as_ref() != bytes.as_ref() {
                return Err(Error::Invalid("conflicting verified piece".into()));
            }

            entry.touched = touched;
            return Ok(PieceLease(entry.piece.clone()));
        }

        // Plan eviction before mutating the cache. An unsuccessful
        // admission must not discard unrelated cached data.
        let mut candidates: Vec<_> = state
            .entries
            .iter()
            .filter(|(_, entry)| Arc::strong_count(&entry.piece) == 1)
            .map(|(&key, entry)| (key, entry.touched, entry.piece.bytes.len() as u64))
            .collect();

        candidates.sort_unstable_by_key(|&(key, touched, _)| (touched, key));

        let mut projected_bytes = self.budget.used();
        let mut projected_entries = state.entries.len();
        let mut victims = Vec::new();

        for (key, _, length) in candidates {
            if projected_bytes <= self.budget.limit() - size && projected_entries < self.max_entries
            {
                break;
            }

            projected_bytes -= length;
            projected_entries -= 1;
            victims.push(key);
        }

        if projected_bytes > self.budget.limit() - size || projected_entries >= self.max_entries {
            return Err(Error::Exhausted("torrent piece cache"));
        }

        for key in victims {
            state.entries.remove(&key);
            state.evictions = state.evictions.saturating_add(1);
        }

        let reservation = self.budget.reserve(size)?;

        let piece = Arc::new(Piece {
            bytes,
            _reservation: reservation,
        });

        state.entries.insert(
            id,
            Entry {
                piece: piece.clone(),
                touched,
            },
        );

        Ok(PieceLease(piece))
    }

    /// Remove all unleased pieces and return the number removed.
    pub fn clear_unpinned(&self) -> Result<usize> {
        let mut state = self.state.lock().map_err(|_| Error::Task)?;
        let before = state.entries.len();

        state
            .entries
            .retain(|_, entry| Arc::strong_count(&entry.piece) > 1);

        let removed = before - state.entries.len();
        state.evictions = state.evictions.saturating_add(removed as u64);

        Ok(removed)
    }

    /// Return a consistent snapshot of logical cache usage.
    pub fn stats(&self) -> Result<CacheStats> {
        let state = self.state.lock().map_err(|_| Error::Task)?;

        Ok(CacheStats {
            capacity_bytes: self.budget.limit(),
            used_bytes: self.budget.used(),
            pieces: state.entries.len(),
            evictions: state.evictions,
        })
    }
}
