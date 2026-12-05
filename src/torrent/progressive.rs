//! Demand-driven range reading over verified torrent pieces.
//!
//! The provider is responsible for fetching and verifying pieces.
//! Only requested pieces are fetched; the complete torrent payload
//! is never allocated by this reader.

use super::cache::{CacheStats, PieceCache, PieceId};
use crate::core::{Error, Result};
use std::{future::Future, sync::Arc};

/// Byte layout of a torrent payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceLayout {
    total_bytes: u64,
    piece_bytes: u64,
}

/// A contiguous interval within one torrent piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceRange {
    /// Torrent-wide piece identifier.
    pub piece: PieceId,
    /// Offset within the piece.
    pub offset: usize,
    /// Number of bytes requested from the piece.
    pub length: usize,
}

impl PieceLayout {
    /// Validate the payload and piece sizes.
    pub fn new(total_bytes: u64, piece_bytes: u64) -> Result<Self> {
        if total_bytes == 0 || piece_bytes == 0 {
            return Err(Error::Invalid("torrent layout must be non-empty".into()));
        }

        if usize::try_from(piece_bytes).is_err() {
            return Err(Error::Invalid("piece size exceeds platform limits".into()));
        }

        let count = total_bytes.div_ceil(piece_bytes);

        if count > u64::from(u32::MAX) + 1 {
            return Err(Error::Invalid("torrent contains too many pieces".into()));
        }

        Ok(Self {
            total_bytes,
            piece_bytes,
        })
    }

    /// Total logical payload size.
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Nominal piece size.
    pub fn piece_bytes(&self) -> u64 {
        self.piece_bytes
    }

    /// Expected payload size of a particular piece.
    pub fn piece_length(&self, piece: PieceId) -> Result<usize> {
        let start = u64::from(piece)
            .checked_mul(self.piece_bytes)
            .ok_or_else(|| Error::Invalid("piece offset overflow".into()))?;

        if start >= self.total_bytes {
            return Err(Error::Invalid("piece outside torrent payload".into()));
        }

        Ok((self.total_bytes - start).min(self.piece_bytes) as usize)
    }

    /// Map a byte interval to its first piece segment.
    ///
    /// Returns None at EOF or for an empty request.
    pub fn segment(&self, offset: u64, requested: usize) -> Result<Option<PieceRange>> {
        if offset > self.total_bytes {
            return Err(Error::Invalid(
                "range starts outside torrent payload".into(),
            ));
        }

        if offset == self.total_bytes || requested == 0 {
            return Ok(None);
        }

        let piece = (offset / self.piece_bytes) as PieceId;
        let within = (offset % self.piece_bytes) as usize;
        let available = self.piece_length(piece)? - within;

        Ok(Some(PieceRange {
            piece,
            offset: within,
            length: requested.min(available),
        }))
    }
}

/// Demand-driven reader backed by a bounded verified-piece cache.
///
/// Each reader and its cache are scoped to one torrent payload.
pub struct ProgressiveReader {
    layout: PieceLayout,
    cache: Arc<PieceCache>,
}

impl ProgressiveReader {
    /// Construct a reader with independent byte and entry limits.
    pub fn new(
        layout: PieceLayout,
        max_cache_bytes: u64,
        max_cache_entries: usize,
    ) -> Result<Self> {
        if max_cache_bytes < layout.piece_bytes.min(layout.total_bytes) {
            return Err(Error::Invalid(
                "cache cannot hold one complete piece".into(),
            ));
        }

        Ok(Self {
            layout,
            cache: Arc::new(PieceCache::new(max_cache_bytes, max_cache_entries)?),
        })
    }

    /// Return current cache accounting.
    pub fn stats(&self) -> Result<CacheStats> {
        self.cache.stats()
    }

    /// Read at most one piece segment into a caller-owned buffer.
    ///
    /// The provider must return a complete, independently verified
    /// piece. No provider call occurs on a cache hit.
    ///
    /// A short successful read is normal at a piece boundary.
    pub async fn read_at<F, Fut>(&self, offset: u64, output: &mut [u8], fetch: F) -> Result<usize>
    where
        F: FnOnce(PieceId) -> Fut,
        Fut: Future<Output = Result<Box<[u8]>>>,
    {
        let Some(range) = self.layout.segment(offset, output.len())? else {
            return Ok(0);
        };

        let lease = match self.cache.get(range.piece)? {
            Some(lease) => lease,
            None => {
                let bytes = fetch(range.piece).await?;
                let expected = self.layout.piece_length(range.piece)?;

                if bytes.len() != expected {
                    return Err(Error::Invalid(
                        "provider returned incorrect piece length".into(),
                    ));
                }

                self.cache.insert_verified(range.piece, bytes)?
            }
        };

        let end = range.offset + range.length;

        output[..range.length].copy_from_slice(&lease.as_bytes()[range.offset..end]);

        Ok(range.length)
    }
}
