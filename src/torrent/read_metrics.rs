//! Shared counters for public readers, independent of backend stream ownership.
use crate::{Error, Result};
use std::{
    io::{self, SeekFrom},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};

#[derive(Default)]
pub(super) struct Counters {
    pub(super) readers: AtomicUsize,
    pub(super) delivered: AtomicU64,
}

pub(super) struct Metered<R> {
    inner: R,
    counters: Arc<Counters>,
}
impl<R> Metered<R> {
    pub(super) fn new(inner: R, counters: Arc<Counters>) -> Result<Self> {
        counters
            .readers
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                count.checked_add(1)
            })
            .map_err(|_| Error::Exhausted("torrent reader counter"))?;
        Ok(Self { inner, counters })
    }
}
impl<R> Drop for Metered<R> {
    fn drop(&mut self) {
        self.counters.readers.fetch_sub(1, Ordering::Relaxed);
    }
}
impl<R: AsyncRead + Unpin> AsyncRead for Metered<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buffer);
        if matches!(result, Poll::Ready(Ok(()))) {
            let delivered = buffer.filled().len().saturating_sub(before) as u64;
            let _ =
                self.counters
                    .delivered
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                        Some(count.saturating_add(delivered))
                    });
        }
        result
    }
}
impl<R: AsyncSeek + Unpin> AsyncSeek for Metered<R> {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        Pin::new(&mut self.inner).start_seek(position)
    }
    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(&mut self.inner).poll_complete(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    #[tokio::test]
    async fn counts_repeat_reads_and_releases_gauge() {
        let counters = Arc::new(Counters::default());
        let mut reader =
            Metered::new(std::io::Cursor::new(vec![1, 2, 3]), counters.clone()).unwrap();
        let mut bytes = [0; 2];
        reader.read_exact(&mut bytes).await.unwrap();
        reader.seek(SeekFrom::Start(0)).await.unwrap();
        reader.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, [1, 2]);
        assert_eq!(counters.delivered.load(Ordering::Relaxed), 4);
        assert_eq!(counters.readers.load(Ordering::Relaxed), 1);
        drop(reader);
        assert_eq!(counters.readers.load(Ordering::Relaxed), 0);
    }
    #[test]
    fn reader_counter_exhaustion_is_reported_without_wrapping() {
        let counters = Arc::new(Counters::default());
        counters.readers.store(usize::MAX, Ordering::Relaxed);
        assert!(matches!(
            Metered::new(std::io::Cursor::new(Vec::<u8>::new()), counters.clone()),
            Err(Error::Exhausted("torrent reader counter"))
        ));
        assert_eq!(counters.readers.load(Ordering::Relaxed), usize::MAX);
    }

    #[tokio::test]
    async fn delivered_counter_saturates_without_wrapping() {
        let counters = Arc::new(Counters::default());
        counters.delivered.store(u64::MAX - 1, Ordering::Relaxed);
        let mut reader =
            Metered::new(std::io::Cursor::new(vec![1, 2, 3]), counters.clone()).unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, [1, 2, 3]);
        assert_eq!(counters.delivered.load(Ordering::Relaxed), u64::MAX);
    }
}
