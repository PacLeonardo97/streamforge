//! HTTP(S) inputs with explicit destination allowlists, DNS pinning, bounded
//! client pooling, and proven HTTP Range seeking with sequential fallback.
//!
//! No proxy or redirect is followed, and no global TLS provider is installed.
//! Seekability is advertised only when the server proves RFC 9110 Range support
//! via a validated `206 Partial Content` response with a well-formed
//! `Content-Range`. Resource identity (`ETag` / `Last-Modified` via `If-Range`)
//! is validated across seeks so mutated resources are rejected rather than
//! silently stitched.
use crate::core::{
    Budget, CancellationToken, Capabilities, Error, OpenFuture, OpenedSource, Reader, Reservation,
    Result, Source, SourceProvider,
};
use futures_util::StreamExt;
use rustls_platform_verifier::BuilderVerifierExt;
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    io::SeekFrom,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio_util::io::StreamReader;

const MAX_POOLED_CLIENTS: usize = 32;
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Explicit HTTP destination and body policy. Empty allowlists reject all hosts.
#[derive(Clone)]
pub struct Config {
    /// Allowed resolved IP/port pairs, checked before connecting.
    pub allowed: Vec<SocketAddr>,
    /// Maximum active opened responses.
    pub connections: u64,
    /// Maximum response bytes (including unknown-length responses and total seekable reads).
    pub response_bytes: u64,
    /// Entire request/open timeout and per-range request timeout.
    pub timeout: Duration,
    /// Maximum resolved addresses accepted per hostname.
    pub dns_addresses: usize,
}

/// Observable bounded client-pool counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStats {
    /// Number of currently cached pinned clients.
    pub cached_clients: usize,
    /// Number of requests that reused an existing pinned client.
    pub hits: u64,
    /// Number of requests that built a new pinned client.
    pub misses: u64,
    /// Number of clients evicted because the bounded cache was full.
    pub evictions: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PoolKey {
    scheme: String,
    host: String,
    port: u16,
    addresses: Vec<SocketAddr>,
}

#[derive(Default)]
struct ClientPool {
    clients: HashMap<PoolKey, reqwest::Client>,
    order: VecDeque<PoolKey>,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl ClientPool {
    fn get_or_insert(
        &mut self,
        key: PoolKey,
        build: impl FnOnce(&[SocketAddr]) -> Result<reqwest::Client>,
    ) -> Result<reqwest::Client> {
        if let Some(client) = self.clients.get(&key) {
            self.hits = self.hits.saturating_add(1);
            return Ok(client.clone());
        }
        let client = build(&key.addresses)?;
        self.misses = self.misses.saturating_add(1);
        if self.clients.len() >= MAX_POOLED_CLIENTS
            && let Some(oldest) = self.order.pop_front()
        {
            self.clients.remove(&oldest);
            self.evictions = self.evictions.saturating_add(1);
        }
        self.order.push_back(key.clone());
        self.clients.insert(key, client.clone());
        Ok(client)
    }

    fn invalidate_all(&mut self) {
        self.clients.clear();
        self.order.clear();
    }

    fn stats(&self) -> PoolStats {
        PoolStats {
            cached_clients: self.clients.len(),
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
        }
    }
}

struct SharedHttp {
    config: Config,
    budget: Budget,
    tls: rustls::ClientConfig,
    pool: Mutex<ClientPool>,
}

impl SharedHttp {
    async fn resolve_and_client(
        &self,
        url: &url::Url,
        cancel: &CancellationToken,
    ) -> Result<reqwest::Client> {
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::Invalid("invalid HTTP source URL".into()));
        }
        let host = url
            .host_str()
            .ok_or_else(|| Error::Invalid("missing HTTP hostname".into()))?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| Error::Invalid("missing HTTP port".into()))?;

        let mut addresses: Vec<_> = crate::core::bounded(cancel, self.config.timeout, async {
            let resolved: Vec<_> = tokio::net::lookup_host((host, port))
                .await?
                .take(self.config.dns_addresses + 1)
                .collect();
            Ok(resolved)
        })
        .await?;

        if addresses.is_empty()
            || addresses.len() > self.config.dns_addresses
            || addresses.iter().any(|a| !self.config.allowed.contains(a))
        {
            return Err(Error::Invalid(
                "HTTP destination denied by allowlist".into(),
            ));
        }

        addresses.sort_unstable();
        addresses.dedup();

        let key = PoolKey {
            scheme: url.scheme().to_ascii_lowercase(),
            host: host.to_ascii_lowercase(),
            port,
            addresses,
        };

        let max_idle = usize::try_from(self.config.connections.min(16)).unwrap_or(16);
        let mut pool = self
            .pool
            .lock()
            .map_err(|_| Error::Provider("HTTP client pool lock poisoned".into()))?;
        pool.get_or_insert(key, |pinned| {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(self.config.timeout)
                .pool_max_idle_per_host(max_idle)
                .pool_idle_timeout(POOL_IDLE_TIMEOUT)
                .resolve_to_addrs(host, pinned)
                .tls_backend_preconfigured(self.tls.clone())
                .build()
                .map_err(|_| Error::Provider("HTTP client configuration failed".into()))
        })
    }
}

/// A provider shares admission and bounded pinned client pooling across its opened readers.
#[derive(Clone)]
pub struct HttpProvider {
    shared: Arc<SharedHttp>,
}

impl HttpProvider {
    /// Configure explicit ring crypto and OS certificate verification locally.
    /// Does not install or change the process-wide crypto provider.
    pub fn new(config: Config) -> Result<Self> {
        if config.connections == 0
            || config.response_bytes == 0
            || config.timeout.is_zero()
            || config.dns_addresses == 0
            || config.dns_addresses > 1024
        {
            return Err(Error::Invalid("HTTP limits must be positive".into()));
        }
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Invalid("TLS protocols unavailable".into()))?
        .with_platform_verifier()
        .map_err(|_| Error::Provider("platform trust store unavailable".into()))?
        .with_no_client_auth();
        Ok(Self {
            shared: Arc::new(SharedHttp {
                budget: Budget::new("HTTP connections", config.connections),
                config,
                tls,
                pool: Mutex::new(ClientPool::default()),
            }),
        })
    }

    /// Observe current bounded client-pool statistics.
    pub fn pool_stats(&self) -> PoolStats {
        self.shared
            .pool
            .lock()
            .map(|p| p.stats())
            .unwrap_or_default()
    }

    /// Evict all cached pinned HTTP clients, forcing fresh connections on subsequent opens.
    pub fn invalidate_pool(&self) {
        if let Ok(mut pool) = self.shared.pool.lock() {
            pool.invalidate_all();
        }
    }

    /// Open an HTTP(S) source while emitting bounded lifecycle events
    /// (`Started`, `Buffering`, `Seeked`, `Failed`, `Stopped`) to `events`.
    pub async fn open_with_events(
        &self,
        source: &Source,
        events: &crate::core::Events,
        cancel: &CancellationToken,
    ) -> Result<OpenedSource> {
        self.open_inner(source, Some(events.clone()), cancel).await
    }

    async fn open_inner(
        &self,
        source: &Source,
        events: Option<crate::core::Events>,
        cancel: &CancellationToken,
    ) -> Result<OpenedSource> {
        let Source::Http(url) = source else {
            return Err(Error::Unsupported("HTTP(S) sources only"));
        };
        let permit = self.shared.budget.reserve(1)?;
        let client = self.shared.resolve_and_client(url, cancel).await?;
        let response = crate::core::bounded(cancel, self.shared.config.timeout, async {
            let first = client
                .get(url.clone())
                .header(reqwest::header::RANGE, "bytes=0-")
                .send()
                .await
                .map_err(|_| Error::Provider("HTTP request failed".into()))?;
            if first.status() == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
                // Safely fall back to a plain GET for empty (0-byte) or non-rangeable resources.
                let fallback = client
                    .get(url.clone())
                    .send()
                    .await
                    .map_err(|_| Error::Provider("HTTP request failed".into()))?;
                return Ok(fallback);
            }
            Ok(first)
        })
        .await?;

        match response.status() {
            reqwest::StatusCode::OK => {
                let length = response.content_length();
                if length.is_some_and(|n| n > self.shared.config.response_bytes) {
                    return Err(Error::Exhausted("HTTP response bytes"));
                }
                if let Some(ev) = &events {
                    let _ = ev.try_send(crate::core::Event::Started);
                }
                let reader = CancelledReader {
                    reader: response_to_bounded_reader(response, self.shared.config.response_bytes),
                    cancelled: Box::pin(cancel.clone().cancelled_owned()),
                    _permit: permit,
                };
                Ok(OpenedSource {
                    reader: Reader::Sequential(Box::new(reader)),
                    capabilities: Capabilities {
                        seekable: false,
                        length,
                    },
                })
            }
            reqwest::StatusCode::PARTIAL_CONTENT => {
                let range_hdr = response
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        Error::Invalid("HTTP 206 missing Content-Range header".into())
                    })?;
                let cr = parse_content_range(range_hdr)
                    .ok_or_else(|| Error::Invalid("invalid HTTP Content-Range header".into()))?;
                if cr.start != 0 {
                    return Err(Error::Invalid(
                        "initial HTTP 206 response must start at byte 0".into(),
                    ));
                }
                if cr.total > self.shared.config.response_bytes {
                    return Err(Error::Exhausted("HTTP response bytes"));
                }
                let expected_span = cr
                    .span_len()
                    .ok_or_else(|| Error::Invalid("HTTP Content-Range overflow".into()))?;
                if let Some(cl) = response.content_length()
                    && cl != expected_span
                {
                    return Err(Error::Invalid(
                        "HTTP 206 Content-Length does not match Content-Range".into(),
                    ));
                }
                let identity = ResourceIdentity::from_headers(response.headers());
                if !identity.is_strong_validator() {
                    // Without a strong ETag or Last-Modified, we cannot prove the resource
                    // will not mutate across subsequent Range seeks. Fall back safely to sequential.
                    let (seq_response, seq_len) = if cr.end + 1 == cr.total {
                        (response, Some(cr.total))
                    } else {
                        drop(response);
                        let full =
                            crate::core::bounded(cancel, self.shared.config.timeout, async {
                                client.get(url.clone()).send().await.map_err(|_| {
                                    Error::Provider("HTTP fallback request failed".into())
                                })
                            })
                            .await?;
                        if full.status() != reqwest::StatusCode::OK {
                            return Err(Error::Provider(format!(
                                "HTTP fallback status {}",
                                full.status().as_u16()
                            )));
                        }
                        let len = full.content_length();
                        if len.is_some_and(|n| n > self.shared.config.response_bytes) {
                            return Err(Error::Exhausted("HTTP response bytes"));
                        }
                        (full, len)
                    };
                    if let Some(ev) = &events {
                        let _ = ev.try_send(crate::core::Event::Started);
                    }
                    let reader = CancelledReader {
                        reader: response_to_bounded_reader(
                            seq_response,
                            self.shared.config.response_bytes,
                        ),
                        cancelled: Box::pin(cancel.clone().cancelled_owned()),
                        _permit: permit,
                    };
                    return Ok(OpenedSource {
                        reader: Reader::Sequential(Box::new(reader)),
                        capabilities: Capabilities {
                            seekable: false,
                            length: seq_len,
                        },
                    });
                }

                if let Some(ev) = &events {
                    let _ = ev.try_send(crate::core::Event::Started);
                }
                let initial_reader = response_to_bounded_reader(response, expected_span);
                let range_reader = HttpRangeReader {
                    shared: Arc::clone(&self.shared),
                    url: url.clone(),
                    cancel: cancel.clone(),
                    cancelled: Box::pin(cancel.clone().cancelled_owned()),
                    identity,
                    events,
                    total_len: cr.total,
                    pos: 0,
                    remaining_budget: self.shared.config.response_bytes,
                    state: RangeState::Streaming {
                        reader: initial_reader,
                        stream_end: cr.end,
                    },
                    _permit: permit,
                };
                Ok(OpenedSource {
                    reader: Reader::Seekable(Box::new(range_reader)),
                    capabilities: Capabilities {
                        seekable: true,
                        length: Some(cr.total),
                    },
                })
            }
            status => Err(Error::Provider(format!(
                "HTTP source status {}",
                status.as_u16()
            ))),
        }
    }
}

impl SourceProvider for HttpProvider {
    fn open<'a>(&'a self, source: &'a Source, cancel: &'a CancellationToken) -> OpenFuture<'a> {
        Box::pin(async move { self.open_inner(source, None, cancel).await })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ContentRange {
    start: u64,
    end: u64,
    total: u64,
}

impl ContentRange {
    fn span_len(self) -> Option<u64> {
        self.end.checked_sub(self.start)?.checked_add(1)
    }
}

/// Strictly parse an RFC 9110 `Content-Range: bytes <start>-<end>/<total>` header.
/// Rejects unsatisfied `*` ranges, unknown totals, inverted bounds, or overflow.
fn parse_content_range(header: &str) -> Option<ContentRange> {
    let rest = header.trim().strip_prefix("bytes ")?;
    let (range_part, total_part) = rest.split_once('/')?;
    let total = total_part.trim().parse::<u64>().ok()?;
    if total == 0 {
        return None;
    }
    let (start_part, end_part) = range_part.split_once('-')?;
    let start = start_part.trim().parse::<u64>().ok()?;
    let end = end_part.trim().parse::<u64>().ok()?;
    if start > end || end >= total {
        return None;
    }
    Some(ContentRange { start, end, total })
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ResourceIdentity {
    strong_etag: Option<String>,
    last_modified: Option<String>,
}

fn is_strong_etag(raw: &str) -> bool {
    raw.len() >= 2
        && raw.starts_with('"')
        && raw.ends_with('"')
        && !raw.starts_with("W/")
        && !raw.starts_with("w/")
}

impl ResourceIdentity {
    fn from_headers(headers: &reqwest::header::HeaderMap) -> Self {
        let strong_etag = headers
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|e| is_strong_etag(e))
            .map(str::to_owned);
        let last_modified = headers
            .get(reqwest::header::LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Self {
            strong_etag,
            last_modified,
        }
    }

    fn is_strong_validator(&self) -> bool {
        self.strong_etag.is_some() || self.last_modified.is_some()
    }

    fn if_range_value(&self) -> Option<&str> {
        self.strong_etag
            .as_deref()
            .or(self.last_modified.as_deref())
    }

    fn matches(&self, headers: &reqwest::header::HeaderMap) -> bool {
        if let Some(expected) = &self.strong_etag {
            let actual = headers
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(str::trim);
            if actual != Some(expected.as_str()) {
                return false;
            }
        }
        if let Some(expected) = &self.last_modified {
            let actual = headers
                .get(reqwest::header::LAST_MODIFIED)
                .and_then(|v| v.to_str().ok())
                .map(str::trim);
            if actual != Some(expected.as_str()) {
                return false;
            }
        }
        true
    }
}

fn response_to_bounded_reader(
    response: reqwest::Response,
    limit: u64,
) -> Box<dyn AsyncRead + Unpin + Send> {
    let mut remaining = limit;
    let stream = response.bytes_stream().map(move |item| {
        let bytes = item.map_err(|_| std::io::Error::other("HTTP body failed"))?;
        if bytes.len() as u64 > remaining {
            return Err(std::io::Error::other("HTTP response limit exceeded"));
        }
        remaining -= bytes.len() as u64;
        Ok(bytes)
    });
    Box::new(StreamReader::new(Box::pin(stream)))
}

type RangeFetchFuture =
    Pin<Box<dyn Future<Output = std::io::Result<(Box<dyn AsyncRead + Unpin + Send>, u64)>> + Send>>;

enum RangeState {
    Idle,
    Fetching(RangeFetchFuture),
    Streaming {
        reader: Box<dyn AsyncRead + Unpin + Send>,
        stream_end: u64,
    },
}

struct HttpRangeReader {
    shared: Arc<SharedHttp>,
    url: url::Url,
    cancel: CancellationToken,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    identity: ResourceIdentity,
    events: Option<crate::core::Events>,
    total_len: u64,
    pos: u64,
    remaining_budget: u64,
    state: RangeState,
    _permit: Reservation,
}

impl HttpRangeReader {
    fn start_fetch(&mut self) {
        if let Some(ev) = &self.events {
            let _ = ev.try_send(crate::core::Event::Buffering(crate::core::BufferingEvent {
                buffered_bytes: 0,
                target_bytes: Some(self.total_len.saturating_sub(self.pos)),
                ready: false,
            }));
        }
        let shared = Arc::clone(&self.shared);
        let url = self.url.clone();
        let cancel = self.cancel.clone();
        let identity = self.identity.clone();
        let start_pos = self.pos;
        let expected_total = self.total_len;

        let fut = async move {
            let client = shared
                .resolve_and_client(&url, &cancel)
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            let response = crate::core::bounded(&cancel, shared.config.timeout, async {
                let mut req = client
                    .get(url.clone())
                    .header(reqwest::header::RANGE, format!("bytes={start_pos}-"));
                if let Some(if_range) = identity.if_range_value() {
                    req = req.header(reqwest::header::IF_RANGE, if_range);
                }
                req.send()
                    .await
                    .map_err(|_| Error::Provider("HTTP range request failed".into()))
            })
            .await
            .map_err(|e| match e {
                Error::Cancelled => {
                    std::io::Error::new(std::io::ErrorKind::Interrupted, "HTTP range cancelled")
                }
                Error::Timeout => {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP range timed out")
                }
                other => std::io::Error::other(other.to_string()),
            })?;

            match response.status() {
                reqwest::StatusCode::PARTIAL_CONTENT => {
                    let range_hdr = response
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .ok_or_else(|| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "HTTP 206 missing Content-Range",
                            )
                        })?;
                    let cr = parse_content_range(range_hdr).ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "invalid HTTP Content-Range",
                        )
                    })?;
                    if cr.start != start_pos || cr.total != expected_total {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "HTTP resource size or range start changed",
                        ));
                    }
                    if !identity.matches(response.headers()) {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "HTTP resource ETag changed during seek",
                        ));
                    }
                    let expected_span = cr.span_len().ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "HTTP Content-Range overflow",
                        )
                    })?;
                    if let Some(cl) = response.content_length()
                        && cl != expected_span
                    {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "HTTP 206 Content-Length mismatch",
                        ));
                    }
                    let reader = response_to_bounded_reader(response, expected_span);
                    Ok((reader, cr.end))
                }
                reqwest::StatusCode::OK => Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "HTTP server returned 200 instead of 206 (resource changed or Range ignored)",
                )),
                reqwest::StatusCode::RANGE_NOT_SATISFIABLE => Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "HTTP 416 Range Not Satisfiable",
                )),
                status => Err(std::io::Error::other(format!(
                    "HTTP range status {}",
                    status.as_u16()
                ))),
            }
        };

        self.state = RangeState::Fetching(Box::pin(fut));
    }
}

impl AsyncRead for HttpRangeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            self.state = RangeState::Idle;
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "HTTP read cancelled",
            )));
        }
        if self.pos >= self.total_len || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            match &mut self.state {
                RangeState::Idle => {
                    self.start_fetch();
                }
                RangeState::Fetching(fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok((reader, stream_end))) => {
                        if let Some(ev) = &self.events {
                            let span = stream_end.saturating_sub(self.pos).saturating_add(1);
                            let _ = ev.try_send(crate::core::Event::Buffering(
                                crate::core::BufferingEvent {
                                    buffered_bytes: span,
                                    target_bytes: Some(span),
                                    ready: true,
                                },
                            ));
                        }
                        self.state = RangeState::Streaming { reader, stream_end };
                    }
                    Poll::Ready(Err(err)) => {
                        self.state = RangeState::Idle;
                        return Poll::Ready(Err(err));
                    }
                },
                RangeState::Streaming { reader, stream_end } => {
                    let before = buf.filled().len();
                    let poll = Pin::new(reader).poll_read(cx, buf);
                    match poll {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            self.state = RangeState::Idle;
                            return Poll::Ready(Err(err));
                        }
                        Poll::Ready(Ok(())) => {
                            let n = (buf.filled().len() - before) as u64;
                            if n == 0 {
                                // Current range segment ended.
                                let ended_at = *stream_end;
                                self.state = RangeState::Idle;
                                if self.pos <= ended_at {
                                    // Premature EOF before advertised range end.
                                    return Poll::Ready(Err(std::io::Error::new(
                                        std::io::ErrorKind::UnexpectedEof,
                                        "HTTP range stream truncated before Content-Range end",
                                    )));
                                }
                                if self.pos < self.total_len {
                                    // Server returned a partial chunk; fetch next range.
                                    continue;
                                }
                                return Poll::Ready(Ok(()));
                            }
                            if n > self.remaining_budget {
                                self.state = RangeState::Idle;
                                return Poll::Ready(Err(std::io::Error::other(
                                    "HTTP response limit exceeded",
                                )));
                            }
                            self.remaining_budget -= n;
                            self.pos = self.pos.saturating_add(n);
                            return Poll::Ready(Ok(()));
                        }
                    }
                }
            }
        }
    }
}

impl AsyncSeek for HttpRangeReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> std::io::Result<()> {
        if self.cancel.is_cancelled() {
            self.state = RangeState::Idle;
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "HTTP seek cancelled",
            ));
        }
        let target: u64 = match position {
            SeekFrom::Start(offset) => offset,
            SeekFrom::Current(delta) => {
                let next = i128::from(self.pos) + i128::from(delta);
                if next < 0 || next > i128::from(u64::MAX) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "invalid seek to negative or overflowing position",
                    ));
                }
                next as u64
            }
            SeekFrom::End(delta) => {
                let next = i128::from(self.total_len) + i128::from(delta);
                if next < 0 || next > i128::from(u64::MAX) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "invalid seek before start of HTTP resource",
                    ));
                }
                next as u64
            }
        };
        if target != self.pos {
            self.pos = target;
            self.state = RangeState::Idle;
            if let Some(ev) = &self.events {
                let _ = ev.try_send(crate::core::Event::Seeked(target));
            }
        }
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        if self.cancel.is_cancelled() {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "HTTP seek cancelled",
            )));
        }
        Poll::Ready(Ok(self.pos))
    }
}

struct CancelledReader {
    reader: Box<dyn AsyncRead + Unpin + Send>,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    _permit: Reservation,
}
impl AsyncRead for CancelledReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "HTTP read cancelled",
            )));
        }
        Pin::new(&mut self.reader).poll_read(cx, buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_range_parser_rejects_malformed_and_overflow() {
        assert_eq!(
            parse_content_range("bytes 0-9/10"),
            Some(ContentRange {
                start: 0,
                end: 9,
                total: 10
            })
        );
        for bad in [
            "",
            "items 0-9/10",
            "bytes */10",
            "bytes 0-9/*",
            "bytes 0-0/0",
            "bytes 10-9/20",
            "bytes 0-10/10",
            "bytes -1-5/10",
        ] {
            assert_eq!(parse_content_range(bad), None, "bad={bad}");
        }
    }
}
