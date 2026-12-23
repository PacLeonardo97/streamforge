//! Loopback-only HTTP/1.1 byte-range bridge with bounded connections and headers.
use crate::core::{CancellationToken, Error, Reader, Result, SeekableRead};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};
/// Future opening an independent random-access reader.
pub type ReaderFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Box<dyn SeekableRead>>> + Send + 'a>>;
/// Shared read-only source; every request gets its own reader and seek position.
pub trait RangeSource: Send + Sync {
    /// Exact advertised byte length.
    fn length(&self) -> u64;
    /// Open a reader. Errors terminate the request.
    fn reader(&self) -> ReaderFuture<'_>;
}
/// Share one selected torrent file with the bridge. Drop all bridges/readers before
/// expecting storage reservations to be released.
pub struct TorrentFile {
    torrent: Arc<super::Torrent>,
    index: usize,
    length: u64,
}
impl TorrentFile {
    /// Validate a file selection.
    pub fn new(torrent: Arc<super::Torrent>, index: usize) -> Result<Self> {
        let length = torrent
            .files()
            .get(index)
            .ok_or_else(|| Error::Invalid("invalid file index".into()))?
            .length;
        Ok(Self {
            torrent,
            index,
            length,
        })
    }
}
impl RangeSource for TorrentFile {
    fn length(&self) -> u64 {
        self.length
    }
    fn reader(&self) -> ReaderFuture<'_> {
        Box::pin(async {
            match self.torrent.open_reader(self.index).await? {
                Reader::Seekable(r) => Ok(r),
                Reader::Sequential(_) => Err(Error::Unsupported("HTTP Range requires seeking")),
            }
        })
    }
}
/// Consumer-owned local file range source.
pub struct LocalFile {
    path: std::path::PathBuf,
    length: u64,
}
impl LocalFile {
    /// Resolve and validate a regular file. The file is never removed.
    pub async fn open(path: &std::path::Path) -> Result<Self> {
        let path = tokio::fs::canonicalize(path).await?;
        let metadata = tokio::fs::metadata(&path).await?;
        if !metadata.is_file() {
            return Err(Error::Invalid("expected regular file".into()));
        }
        Ok(Self {
            path,
            length: metadata.len(),
        })
    }
}
impl RangeSource for LocalFile {
    fn length(&self) -> u64 {
        self.length
    }
    fn reader(&self) -> ReaderFuture<'_> {
        Box::pin(async {
            let file = tokio::fs::File::open(&self.path).await?;
            if file.metadata().await?.len() != self.length {
                return Err(Error::Invalid("source length changed".into()));
            }
            Ok(Box::new(file) as Box<dyn SeekableRead>)
        })
    }
}
/// HTTP bridge admission and read limits.
pub struct Config {
    /// Maximum concurrent requests; excess connections are closed.
    pub connections: usize,
    /// Maximum request header bytes.
    pub header_bytes: usize,
    /// Maximum inactivity period for stream I/O operations.
    /// Request headers retain a total deadline of this length.
    pub timeout: Duration,
    /// Fixed body copy buffer size.
    pub chunk_bytes: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            connections: 8,
            header_bytes: 8192,
            timeout: Duration::from_secs(60),
            chunk_bytes: 32 * 1024,
        }
    }
}
/// Typed, unforgeable capability handle referencing a live loopback [`Bridge`].
/// Can only be obtained from [`Bridge::endpoint`]; external callers cannot forge arbitrary URLs.
#[derive(Clone, Debug)]
pub struct BridgeEndpoint {
    #[cfg_attr(not(all(feature = "ffmpeg", feature = "rtp")), allow(dead_code))]
    url: Arc<str>,
    cancel: CancellationToken,
}
impl BridgeEndpoint {
    #[cfg(all(feature = "ffmpeg", feature = "rtp"))]
    pub(crate) fn url(&self) -> &str {
        &self.url
    }
    /// Returns `true` while the originating [`Bridge`] has not been shut down or dropped.
    pub fn is_active(&self) -> bool {
        !self.cancel.is_cancelled()
    }
}
/// Owned listening socket and worker task. URL includes a random capability path;
/// consumers must keep it private. Explicit shutdown cancels and joins requests.
pub struct Bridge {
    url: Arc<str>,
    cancel: CancellationToken,
    read_position: Arc<AtomicU64>,
    task: Option<JoinHandle<Result<()>>>,
}
impl Bridge {
    /// Bind an ephemeral IPv4 loopback port. No non-loopback binding is available.
    /// Validation errors start no tasks. Stream I/O has an inactivity limit.
    /// Request headers retain a total deadline.
    pub async fn start(source: Arc<dyn RangeSource>, config: Config) -> Result<Self> {
        if config.connections == 0
            || config.header_bytes < 64
            || config.chunk_bytes == 0
            || config.chunk_bytes > 1024 * 1024
            || config.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid HTTP bridge limits".into()));
        }
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let path = format!("/{}", uuid::Uuid::new_v4());
        let url: Arc<str> = format!("http://{address}{path}").into();
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let read_position = Arc::new(AtomicU64::new(0));
        let position_for_task = Arc::clone(&read_position);
        let task = tokio::spawn(async move {
            let mut requests = JoinSet::new();
            loop {
                tokio::select! {biased;
                                ()=token.cancelled()=>break,
                                result=requests.join_next(),if !requests.is_empty()=>{if let Some(Err(_))=result{return Err(Error::Task);}},
                                accepted=listener.accept()=>{let (socket,_)=accepted?;if requests.len()>=config.connections{drop(socket);continue;}let source=source.clone();let path=path.clone();let token=token.child_token();let header=config.header_bytes;let chunk=config.chunk_bytes;let timeout=config.timeout;let read_pos=Arc::clone(&position_for_task);
                                    requests.spawn(async move {
                    let _ = tokio::select! {
                        biased;
                        () = token.cancelled() => Err(Error::Cancelled),
                        result = serve(
                            socket, source, &path, header, chunk, timeout, read_pos
                        ) => result,
                    };
                });
                                }
                            }
            }
            drop(listener);
            requests.abort_all();
            while requests.join_next().await.is_some() {}
            Ok(())
        });
        Ok(Self {
            url,
            cancel,
            read_position,
            task: Some(task),
        })
    }
    /// Capability URL, never log publicly.
    pub fn url(&self) -> &str {
        &self.url
    }
    /// Typed capability handle bound to this bridge's lifecycle.
    pub fn endpoint(&self) -> BridgeEndpoint {
        BridgeEndpoint {
            url: Arc::clone(&self.url),
            cancel: self.cancel.clone(),
        }
    }
    /// Most recent byte offset delivered by an active `GET` request on this bridge.
    pub fn read_position(&self) -> u64 {
        self.read_position.load(Ordering::Relaxed)
    }
    /// Close listening and active sockets, then join all request workers.
    pub async fn shutdown(mut self) -> Result<()> {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            task.await.map_err(|_| Error::Task)??;
        }
        Ok(())
    }
}
impl Drop for Bridge {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
/// Inclusive byte interval selected by one valid Range header.
#[derive(Debug, PartialEq, Eq)]
pub struct ByteRange {
    /// First included byte.
    pub start: u64,
    /// Last included byte.
    pub end: u64,
}
/// Parse one RFC byte range. Multi-ranges and unsatisfiable ranges return errors.
/// The caller maps these errors to 416 with `Content-Range: bytes */length`.
pub fn parse_range(value: &str, length: u64) -> Result<ByteRange> {
    let bad = || Error::Invalid("unsatisfiable byte range".into());
    let value = value.strip_prefix("bytes=").ok_or_else(bad)?;
    if length == 0 || value.contains(',') {
        return Err(bad());
    }
    let (a, b) = value.split_once('-').ok_or_else(bad)?;
    let decimal = |text: &str| -> Result<u64> {
        if text.is_empty() || !text.bytes().all(|c| c.is_ascii_digit()) {
            return Err(bad());
        }
        text.parse().map_err(|_| bad())
    };
    if a.is_empty() {
        let suffix = decimal(b)?;
        if suffix == 0 {
            return Err(bad());
        }
        return Ok(ByteRange {
            start: length.saturating_sub(suffix),
            end: length - 1,
        });
    }
    let start = decimal(a)?;
    let end = if b.is_empty() {
        length - 1
    } else {
        decimal(b)?.min(length - 1)
    };
    if start >= length || end < start {
        return Err(bad());
    }
    Ok(ByteRange { start, end })
}
async fn respond(
    timeout: Duration,
    socket: &mut TcpStream,
    status: &str,
    headers: &str,
) -> Result<()> {
    let response = format!("HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n");

    tokio::time::timeout(timeout, socket.write_all(response.as_bytes()))
        .await
        .map_err(|_| Error::Timeout)??;

    Ok(())
}
async fn serve(
    mut socket: TcpStream,
    source: Arc<dyn RangeSource>,
    path: &str,
    max_header: usize,
    chunk: usize,
    timeout: Duration,
    read_position: Arc<AtomicU64>,
) -> Result<()> {
    let header_deadline = tokio::time::Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::Invalid("header timeout exceeds clock range".into()))?;

    let mut header = Vec::new();
    let mut byte = [0];
    loop {
        if header.len() >= max_header {
            return respond(
                timeout,
                &mut socket,
                "431 Request Header Fields Too Large",
                "Content-Length: 0\r\n",
            )
            .await;
        }
        let count = tokio::time::timeout_at(header_deadline, socket.read(&mut byte))
            .await
            .map_err(|_| Error::Timeout)??;

        if count == 0 {
            return Ok(());
        }
        header.push(byte[0]);
        if header.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let Ok(text) = std::str::from_utf8(&header) else {
        return respond(
            timeout,
            &mut socket,
            "400 Bad Request",
            "Content-Length: 0\r\n",
        )
        .await;
    };
    let mut lines = text.split("\r\n");
    let request: Vec<_> = lines.next().unwrap_or_default().split(' ').collect();
    if request.len() != 3 || request[2] != "HTTP/1.1" {
        return respond(
            timeout,
            &mut socket,
            "400 Bad Request",
            "Content-Length: 0\r\n",
        )
        .await;
    }
    if request[1] != path {
        return respond(
            timeout,
            &mut socket,
            "404 Not Found",
            "Content-Length: 0\r\n",
        )
        .await;
    }
    if !matches!(request[0], "GET" | "HEAD") {
        return respond(
            timeout,
            &mut socket,
            "405 Method Not Allowed",
            "Allow: GET, HEAD\r\nContent-Length: 0\r\n",
        )
        .await;
    }
    let mut range = None;
    for line in lines.filter(|s| !s.is_empty()) {
        let Some((name, value)) = line.split_once(':') else {
            return respond(
                timeout,
                &mut socket,
                "400 Bad Request",
                "Content-Length: 0\r\n",
            )
            .await;
        };
        if name.eq_ignore_ascii_case("range") {
            if range.is_some() {
                return respond(
                    timeout,
                    &mut socket,
                    "400 Bad Request",
                    "Content-Length: 0\r\n",
                )
                .await;
            }
            range = Some(value.trim());
        }
    }
    let length = source.length();
    let (start, count, status, extra) = if let Some(value) = range {
        match parse_range(value, length) {
            Ok(r) => (
                r.start,
                r.end - r.start + 1,
                "206 Partial Content",
                format!("Content-Range: bytes {}-{}/{length}\r\n", r.start, r.end),
            ),
            Err(_) => {
                return respond(
                    timeout,
                    &mut socket,
                    "416 Range Not Satisfiable",
                    &format!("Content-Range: bytes */{length}\r\nContent-Length: 0\r\n"),
                )
                .await;
            }
        }
    } else {
        (0, length, "200 OK", String::new())
    };
    let mut reader = if request[0] == "GET" && count > 0 {
        let mut r = tokio::time::timeout(timeout, source.reader())
            .await
            .map_err(|_| Error::Timeout)??;

        tokio::time::timeout(timeout, r.seek(std::io::SeekFrom::Start(start)))
            .await
            .map_err(|_| Error::Timeout)??;

        Some(r)
    } else {
        None
    };
    respond(
        timeout,
        &mut socket,
        status,
        &format!(
            "Accept-Ranges: bytes\r\nETag: \"streamforge-bridge-{length}\"\r\nContent-Type: application/octet-stream\r\nContent-Length: {count}\r\n{extra}"
        ),
    )
    .await?;
    if let Some(reader) = reader.as_mut() {
        let mut cursor = start;
        read_position.store(cursor, Ordering::Relaxed);
        let mut remaining = count;
        let mut buffer = vec![0; chunk];
        while remaining > 0 {
            let size = (remaining.min(chunk as u64)) as usize;
            let count = tokio::time::timeout(timeout, reader.read(&mut buffer[..size]))
                .await
                .map_err(|_| Error::Timeout)??;
            if count == 0 {
                return Err(Error::Io(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            let mut written = 0;

            while written < count {
                let sent = tokio::time::timeout(timeout, socket.write(&buffer[written..count]))
                    .await
                    .map_err(|_| Error::Timeout)??;

                if sent == 0 {
                    return Err(Error::Io(std::io::Error::from(
                        std::io::ErrorKind::WriteZero,
                    )));
                }

                written += sent;
            }
            cursor = cursor.saturating_add(count as u64);
            read_position.store(cursor, Ordering::Relaxed);
            remaining -= count as u64;
        }
    }
    tokio::time::timeout(timeout, socket.shutdown())
        .await
        .map_err(|_| Error::Timeout)??;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ranges_cover_suffix_open_and_errors() {
        assert_eq!(
            parse_range("bytes=-4", 10).unwrap(),
            ByteRange { start: 6, end: 9 }
        );
        assert_eq!(
            parse_range("bytes=4-", 10).unwrap(),
            ByteRange { start: 4, end: 9 }
        );
        assert_eq!(
            parse_range("bytes=0-999", 10).unwrap(),
            ByteRange { start: 0, end: 9 }
        );
        for r in [
            "bytes=10-",
            "bytes=5-4",
            "bytes=-0",
            "bytes=0-1,4-5",
            "bytes=+1-3",
            "bytes=18446744073709551616-",
        ] {
            assert!(parse_range(r, 10).is_err());
        }
        assert!(parse_range("bytes=0-", 0).is_err());
    }

    struct DelayedSource {
        data: Vec<u8>,
        delay: Duration,
    }

    impl RangeSource for DelayedSource {
        fn length(&self) -> u64 {
            self.data.len() as u64
        }

        fn reader(&self) -> ReaderFuture<'_> {
            Box::pin(async {
                Ok(Box::new(DelayedReader {
                    cursor: std::io::Cursor::new(self.data.clone()),
                    delay: self.delay,
                    timer: None,
                }) as Box<dyn SeekableRead>)
            })
        }
    }

    struct DelayedReader {
        cursor: std::io::Cursor<Vec<u8>>,
        delay: Duration,
        timer: Option<Pin<Box<tokio::time::Sleep>>>,
    }

    impl tokio::io::AsyncRead for DelayedReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.timer.is_none() {
                self.timer = Some(Box::pin(tokio::time::sleep(self.delay)));
            }

            if let Some(timer) = self.timer.as_mut()
                && timer.as_mut().poll(cx).is_pending()
            {
                return std::task::Poll::Pending;
            }

            self.timer = None;

            Pin::new(&mut self.cursor).poll_read(cx, buffer)
        }
    }

    impl tokio::io::AsyncSeek for DelayedReader {
        fn start_seek(
            mut self: Pin<&mut Self>,
            position: std::io::SeekFrom,
        ) -> std::io::Result<()> {
            Pin::new(&mut self.cursor).start_seek(position)
        }

        fn poll_complete(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<u64>> {
            Pin::new(&mut self.cursor).poll_complete(cx)
        }
    }

    async fn connect_bridge(bridge: &Bridge) -> (TcpStream, String) {
        let (address, path) = bridge
            .url()
            .strip_prefix("http://")
            .unwrap()
            .split_once('/')
            .unwrap();

        let socket = TcpStream::connect(address).await.unwrap();

        (socket, path.to_owned())
    }

    async fn read_response(bridge: &Bridge) -> Vec<u8> {
        let (mut socket, path) = connect_bridge(bridge).await;

        socket
            .write_all(format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
            .await
            .unwrap();

        let mut response = Vec::new();

        socket.read_to_end(&mut response).await.unwrap();

        response
    }

    fn response_body(response: &[u8]) -> &[u8] {
        let position = response
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
            .unwrap();

        &response[position + 4..]
    }

    #[tokio::test]
    async fn active_stream_outlives_previous_global_deadline() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let expected = (0..256)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>();

            let timeout = Duration::from_millis(250);

            let bridge = Bridge::start(
                Arc::new(DelayedSource {
                    data: expected.clone(),
                    delay: Duration::from_millis(50),
                }),
                Config {
                    timeout,
                    chunk_bytes: 16,
                    ..Config::default()
                },
            )
            .await
            .unwrap();

            let started = std::time::Instant::now();

            let response = read_response(&bridge).await;

            assert!(response.starts_with(b"HTTP/1.1 200 OK"));
            assert_eq!(response_body(&response), expected);
            assert!(started.elapsed() > timeout * 2);

            println!("Active transfer: {:?}", started.elapsed());
            println!("Delivered bytes: {}", expected.len());

            bridge.shutdown().await.unwrap();
        })
        .await
        .expect("active stream test deadline");
    }

    #[tokio::test]
    async fn stalled_source_expires_without_full_delivery() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let bridge = Bridge::start(
                Arc::new(DelayedSource {
                    data: vec![42; 256],
                    delay: Duration::from_secs(1),
                }),
                Config {
                    timeout: Duration::from_millis(200),
                    chunk_bytes: 16,
                    ..Config::default()
                },
            )
            .await
            .unwrap();

            let started = std::time::Instant::now();

            let response = read_response(&bridge).await;

            assert!(response.starts_with(b"HTTP/1.1 200 OK"));
            assert!(response_body(&response).is_empty());
            assert!(started.elapsed() < Duration::from_secs(2));

            println!("Idle source closed: {:?}", started.elapsed());

            bridge.shutdown().await.unwrap();
        })
        .await
        .expect("stalled source test deadline");
    }

    #[tokio::test]
    async fn slow_request_headers_retain_total_deadline() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let bridge = Bridge::start(
                Arc::new(DelayedSource {
                    data: vec![42; 128],
                    delay: Duration::ZERO,
                }),
                Config {
                    timeout: Duration::from_millis(300),
                    ..Config::default()
                },
            )
            .await
            .unwrap();

            let (mut socket, _) = connect_bridge(&bridge).await;

            socket.write_all(b"G").await.unwrap();

            let started = std::time::Instant::now();

            for byte in b"ET " {
                tokio::time::sleep(Duration::from_millis(60)).await;

                socket.write_all(&[*byte]).await.unwrap();
            }

            let mut buffer = [0_u8; 1];

            let count = socket.read(&mut buffer).await.unwrap();

            assert_eq!(count, 0);
            assert!(started.elapsed() < Duration::from_secs(1));

            println!("Slow header closed: {:?}", started.elapsed());

            bridge.shutdown().await.unwrap();
        })
        .await
        .expect("slow header test deadline");
    }

    #[tokio::test]
    async fn bridge_tracks_active_read_position_and_endpoint_lifecycle() {
        let bridge = Bridge::start(
            Arc::new(DelayedSource {
                data: (0..256).map(|i| (i % 251) as u8).collect(),
                delay: Duration::ZERO,
            }),
            Config::default(),
        )
        .await
        .unwrap();
        let endpoint = bridge.endpoint();
        assert!(endpoint.is_active());
        assert_eq!(bridge.read_position(), 0);

        let (mut socket, path) = connect_bridge(&bridge).await;
        socket
            .write_all(
                format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\nRange: bytes=64-127\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await.unwrap();
        assert!(response.starts_with(b"HTTP/1.1 206"));
        assert_eq!(bridge.read_position(), 128);

        bridge.shutdown().await.unwrap();
        assert!(!endpoint.is_active());
    }
}
