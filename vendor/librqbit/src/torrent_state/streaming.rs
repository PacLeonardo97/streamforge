use std::{
    collections::VecDeque,
    io::SeekFrom,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Instant,
};

use anyhow::Context;
use dashmap::DashMap;

use librqbit_core::lengths::{CurrentPiece, Lengths, ValidPieceIndex};
use tokio::{
    io::{AsyncRead, AsyncSeek},
    sync::OwnedSemaphorePermit,
};
use tracing::{debug, trace};

use crate::{ManagedTorrent, file_info::FileInfo, storage::TorrentStorage};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

// 32 mb lookahead by default.
const PER_STREAM_BUF_DEFAULT: u64 = 32 * 1024 * 1024;

struct StreamState {
    read_ahead_bytes: u64,
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    waker: Option<Waker>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    fn queue<'a>(&self, lengths: &'a Lengths) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        let start = self.file_abs_offset + self.position.min(self.file_len);
        let end = start
            .saturating_add(self.read_ahead_bytes)
            .min(self.file_abs_offset + self.file_len);
        let dpl = lengths.default_piece_length();
        let start_id = (start / dpl as u64).try_into().unwrap();
        let end_id = end.div_ceil(dpl as u64).try_into().unwrap();
        (start_id..end_id)
            .filter(move |_| start < end)
            .filter_map(|i| lengths.validate_piece_index(i))
    }
}

#[derive(Default)]
pub(crate) struct TorrentStreams {
    next_stream_id: AtomicUsize,
    streams: DashMap<StreamId, StreamState>,
}

impl TorrentStreams {
    fn next_id(&self) -> usize {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        struct Interleave<I> {
            all: VecDeque<I>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    if let Some(piece) = it.next() {
                        self.all.push_back(it);
                        return Some(piece);
                    }
                }
                None
            }
        }

        let mut all: Vec<_> = self.streams.iter().map(|s| s.queue(lengths)).collect();

        // Shuffle to decrease determinism and make queueing fairer.
        use rand::seq::SliceRandom;
        all.shuffle(&mut rand::rng());

        Interleave { all: all.into() }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        self.streams.remove(&stream_id).map(|s| s.1)
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,

    _blocking_permit: OwnedSemaphorePermit,
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

impl AsyncRead for FileStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // if the file is over, return 0
        if self.position == self.file_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        // if the piece is not there, register to wake when it is
        // check if we have the piece for real
        // Keep availability validation and storage access inside
        // the same state-lock scope. Progressive eviction must
        // acquire the corresponding exclusive state lock.
        let buf = tbuf.initialize_unfilled();
        let file_remaining = self.file_len - self.position;

        let bytes_to_read: usize = poll_try_io!(
            (buf.len() as u64)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .try_into()
        );

        if bytes_to_read == 0 {
            return Poll::Ready(Ok(()));
        }

        let buf = &mut buf[..bytes_to_read];
        let start = Instant::now();

        let have = poll_try_io!(self.torrent.shared.spawner.block_in_place(|| {
            self.torrent.with_state(|state| {
                let mut read_verified = |chunks: &crate::chunk_tracker::ChunkTracker,
                                         files: &dyn TorrentStorage|
                 -> anyhow::Result<bool> {
                    let have = chunks.get_have_pieces().as_slice()[current.id.get() as usize];

                    if !have {
                        self.streams
                            .register_waker(self.stream_id, cx.waker().clone());

                        return Ok(false);
                    }

                    files.pread_exact(self.file_id, self.position, buf)?;

                    Ok(true)
                };

                match state {
                    crate::ManagedTorrentState::Paused(paused) => {
                        read_verified(&paused.chunk_tracker, &*paused.files)
                    }
                    crate::ManagedTorrentState::Live(live) => {
                        let guard = live.lock_read("stream_verified_piece");

                        read_verified(guard.get_chunks()?, &*live.files)
                    }
                    state => anyhow::bail!("cannot read torrent in state {}", state.name()),
                }
            })
        }));

        if !have {
            return Poll::Pending;
        }

        trace!(
            buflen = buf.len(),
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        self.streams.drop_stream(self.stream_id);
    }
}

impl ManagedTorrent {
    fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn streams(&self) -> anyhow::Result<Arc<TorrentStreams>> {
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Paused(p) => Ok(p.streams.clone()),
            crate::ManagedTorrentState::Live(l) => Ok(l.streams.clone()),
            s => anyhow::bail!("streams: invalid state {}", s.name()),
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        self.stream_with_read_ahead(file_id, PER_STREAM_BUF_DEFAULT)
            .await
    }

    /// Open a seekable file stream with a configurable read-ahead window.
    ///
    /// The window controls piece scheduling, not total memory usage.
    /// Complete pieces may extend beyond the requested byte window.
    pub async fn stream_with_read_ahead(
        self: Arc<Self>,
        file_id: usize,
        read_ahead_bytes: u64,
    ) -> anyhow::Result<FileStream> {
        anyhow::ensure!(read_ahead_bytes > 0, "read-ahead window must be positive");
        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let (fd_len, fd_offset) = self.with_storage_and_file(
            file_id,
            |_fd, fi| (fi.len, fi.offset_in_torrent),
            &metadata,
        )?;
        let streams = self.streams()?;
        let blocking_permit = self.shared().spawner.semaphore().acquire_owned().await?;
        let s = FileStream {
            stream_id: streams.next_id(),
            streams: streams.clone(),
            file_id,
            position: 0,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            _blocking_permit: blocking_permit,
            torrent: self,
            metadata,
        };
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        streams.streams.insert(
            s.stream_id,
            StreamState {
                read_ahead_bytes,
                file_id,
                position: 0,
                waker: None,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );

        if let Some(live) = s.torrent.live() {
            live.notify_progressive_reader_changed();
        }

        debug!(stream_id = s.stream_id, file_id, "started stream");

        Ok(s)
    }
}

impl FileStream {
    pub fn position(&self) -> u64 {
        self.position
    }

    fn advance(&mut self, diff: u64) {
        self.set_position(self.position + diff)
    }

    fn set_position(&mut self, new_pos: u64) {
        let changed = self.position != new_pos;
        self.position = new_pos;
        self.streams
            .streams
            .get_mut(&self.stream_id)
            .unwrap()
            .value_mut()
            .position = new_pos;

        if changed {
            if let Some(live) = self.torrent.live() {
                live.notify_progressive_reader_changed();
            }
        }
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }
}

#[cfg(test)]
mod progressive_read_ahead_tests {
    use super::*;

    const PIECE: u64 = 256 * 1024;
    const TOTAL: u64 = 128 * 1024 * 1024;

    fn state(position: u64, window: u64) -> StreamState {
        StreamState {
            read_ahead_bytes: window,
            file_id: 0,
            file_len: TOTAL,
            file_abs_offset: 0,
            position,
            waker: None,
        }
    }

    fn lengths() -> Lengths {
        Lengths::new(TOTAL, PIECE as u32).unwrap()
    }

    #[test]
    fn schedules_only_configured_window() {
        let lengths = lengths();
        let state = state(0, 4 * PIECE);

        let pieces: Vec<_> = state.queue(&lengths).map(|piece| piece.get()).collect();

        assert_eq!(pieces, vec![0, 1, 2, 3]);
    }

    #[test]
    fn seek_changes_scheduled_window() {
        let lengths = lengths();
        let state = state(100 * PIECE, 2 * PIECE);

        let pieces: Vec<_> = state.queue(&lengths).map(|piece| piece.get()).collect();

        assert_eq!(pieces, vec![100, 101]);
    }

    #[test]
    fn window_is_clamped_to_file_end() {
        let lengths = lengths();
        let state = state(TOTAL - PIECE, 32 * PIECE);

        let pieces: Vec<_> = state.queue(&lengths).map(|piece| piece.get()).collect();

        assert_eq!(pieces, vec![511]);
    }

    #[test]
    fn unaligned_window_includes_overlapping_pieces() {
        let lengths = lengths();
        let state = state(PIECE - 1, 2);

        let pieces: Vec<_> = state.queue(&lengths).map(|piece| piece.get()).collect();

        assert_eq!(pieces, vec![0, 1]);
    }

    #[test]
    fn eof_schedules_no_pieces() {
        let lengths = lengths();

        assert_eq!(state(TOTAL, PIECE).queue(&lengths).count(), 0);

        assert_eq!(state(TOTAL + PIECE, PIECE).queue(&lengths).count(), 0);
    }

    #[test]
    fn unaligned_file_eof_schedules_no_pieces() {
        let lengths = lengths();

        let mut state = state(100, PIECE);
        state.file_abs_offset = 17;
        state.file_len = 100;

        assert_eq!(state.queue(&lengths).count(), 0);
    }

    #[test]
    fn large_window_does_not_overflow() {
        let lengths = lengths();
        let state = state(PIECE, u64::MAX);

        assert_eq!(state.queue(&lengths).count(), 511);
    }

    #[test]
    fn preserves_original_default_window() {
        let lengths = lengths();

        let state = state(0, PER_STREAM_BUF_DEFAULT);

        assert_eq!(state.queue(&lengths).count(), 128);
    }
}
