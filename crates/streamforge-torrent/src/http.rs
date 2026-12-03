//! Loopback-only HTTP/1.1 byte-range bridge with bounded connections and headers.
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use streamforge_core::{CancellationToken, Error, Reader, Result, SeekableRead};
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
    /// Entire request deadline, including streaming.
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
/// Owned listening socket and worker task. URL includes a random capability path;
/// consumers must keep it private. Explicit shutdown cancels and joins requests.
pub struct Bridge {
    url: String,
    cancel: CancellationToken,
    task: Option<JoinHandle<Result<()>>>,
}
impl Bridge {
    /// Bind an ephemeral IPv4 loopback port. No non-loopback binding is available.
    /// Validation errors start no tasks. Each request receives a global deadline.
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
        let url = format!("http://{address}{path}");
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let task = tokio::spawn(async move {
            let mut requests = JoinSet::new();
            loop {
                tokio::select! {biased;
                    ()=token.cancelled()=>break,
                    result=requests.join_next(),if !requests.is_empty()=>{if let Some(Err(_))=result{return Err(Error::Task);}},
                    accepted=listener.accept()=>{let (socket,_)=accepted?;if requests.len()>=config.connections{drop(socket);continue;}let source=source.clone();let path=path.clone();let token=token.child_token();let header=config.header_bytes;let chunk=config.chunk_bytes;let timeout=config.timeout;
                        requests.spawn(async move{let _=streamforge_core::bounded(&token,timeout,serve(socket,source,&path,header,chunk)).await;});
                    }
                }
            }
            requests.abort_all();
            while requests.join_next().await.is_some() {}
            Ok(())
        });
        Ok(Self {
            url,
            cancel,
            task: Some(task),
        })
    }
    /// Capability URL, never log publicly.
    pub fn url(&self) -> &str {
        &self.url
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
async fn respond(socket: &mut TcpStream, status: &str, headers: &str) -> Result<()> {
    socket
        .write_all(format!("HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n").as_bytes())
        .await?;
    Ok(())
}
async fn serve(
    mut socket: TcpStream,
    source: Arc<dyn RangeSource>,
    path: &str,
    max_header: usize,
    chunk: usize,
) -> Result<()> {
    let mut header = Vec::new();
    let mut byte = [0];
    loop {
        if header.len() >= max_header {
            return respond(
                &mut socket,
                "431 Request Header Fields Too Large",
                "Content-Length: 0\r\n",
            )
            .await;
        }
        if socket.read(&mut byte).await? == 0 {
            return Ok(());
        }
        header.push(byte[0]);
        if header.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let Ok(text) = std::str::from_utf8(&header) else {
        return respond(&mut socket, "400 Bad Request", "Content-Length: 0\r\n").await;
    };
    let mut lines = text.split("\r\n");
    let request: Vec<_> = lines.next().unwrap_or_default().split(' ').collect();
    if request.len() != 3 || request[2] != "HTTP/1.1" {
        return respond(&mut socket, "400 Bad Request", "Content-Length: 0\r\n").await;
    }
    if request[1] != path {
        return respond(&mut socket, "404 Not Found", "Content-Length: 0\r\n").await;
    }
    if !matches!(request[0], "GET" | "HEAD") {
        return respond(
            &mut socket,
            "405 Method Not Allowed",
            "Allow: GET, HEAD\r\nContent-Length: 0\r\n",
        )
        .await;
    }
    let mut range = None;
    for line in lines.filter(|s| !s.is_empty()) {
        let Some((name, value)) = line.split_once(':') else {
            return respond(&mut socket, "400 Bad Request", "Content-Length: 0\r\n").await;
        };
        if name.eq_ignore_ascii_case("range") {
            if range.is_some() {
                return respond(&mut socket, "400 Bad Request", "Content-Length: 0\r\n").await;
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
        let mut r = source.reader().await?;
        r.seek(std::io::SeekFrom::Start(start)).await?;
        Some(r)
    } else {
        None
    };
    respond(&mut socket,status,&format!("Accept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\nContent-Length: {count}\r\n{extra}")).await?;
    if let Some(reader) = reader.as_mut() {
        let mut remaining = count;
        let mut buffer = vec![0; chunk];
        while remaining > 0 {
            let size = (remaining.min(chunk as u64)) as usize;
            let count = reader.read(&mut buffer[..size]).await?;
            if count == 0 {
                return Err(Error::Io(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            socket.write_all(&buffer[..count]).await?;
            remaining -= count as u64;
        }
    }
    socket.shutdown().await?;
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
}
