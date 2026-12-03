//! HTTP(S) inputs with explicit destination allowlists and DNS pinning.
//! Readers are sequential even if the server advertises Range support. No proxy
//! or redirect is followed, and no global TLS provider is installed.
use crate::core::{
    Budget, CancellationToken, Capabilities, Error, OpenFuture, OpenedSource, Reader, Reservation,
    Result, Source, SourceProvider,
};
use futures_util::StreamExt;
use rustls_platform_verifier::BuilderVerifierExt;
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::io::StreamReader;
/// Explicit HTTP destination and body policy. Empty allowlists reject all hosts.
pub struct Config {
    /// Allowed resolved IP/port pairs, checked before connecting.
    pub allowed: Vec<SocketAddr>,
    /// Maximum active opened responses.
    pub connections: u64,
    /// Maximum response bytes (including unknown-length responses).
    pub response_bytes: u64,
    /// Entire response timeout, including body reads.
    pub timeout: Duration,
    /// Maximum resolved addresses accepted per hostname.
    pub dns_addresses: usize,
}
/// A provider shares admission between all its opened readers.
pub struct HttpProvider {
    config: Config,
    budget: Budget,
    tls: rustls::ClientConfig,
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
            budget: Budget::new("HTTP connections", config.connections),
            config,
            tls,
        })
    }
}
impl SourceProvider for HttpProvider {
    fn open<'a>(&'a self, source: &'a Source, cancel: &'a CancellationToken) -> OpenFuture<'a> {
        Box::pin(async move {
            let Source::Http(url) = source else {
                return Err(Error::Unsupported("HTTP(S) sources only"));
            };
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
            let permit = self.budget.reserve(1)?;
            let (response, length) = crate::core::bounded(cancel, self.config.timeout, async {
                let addresses: Vec<_> = tokio::net::lookup_host((host, port))
                    .await?
                    .take(self.config.dns_addresses + 1)
                    .collect();
                if addresses.is_empty()
                    || addresses.len() > self.config.dns_addresses
                    || addresses.iter().any(|a| !self.config.allowed.contains(a))
                {
                    return Err(Error::Invalid(
                        "HTTP destination denied by allowlist".into(),
                    ));
                }
                let client = reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(self.config.timeout)
                    .pool_max_idle_per_host(0)
                    .resolve_to_addrs(host, &addresses)
                    .tls_backend_preconfigured(self.tls.clone())
                    .build()
                    .map_err(|_| Error::Provider("HTTP client configuration failed".into()))?;
                let response = client
                    .get(url.clone())
                    .send()
                    .await
                    .map_err(|_| Error::Provider("HTTP request failed".into()))?;
                if response.status() != reqwest::StatusCode::OK {
                    return Err(Error::Provider(format!(
                        "HTTP source status {}",
                        response.status().as_u16()
                    )));
                }
                let length = response.content_length();
                if length.is_some_and(|n| n > self.config.response_bytes) {
                    return Err(Error::Exhausted("HTTP response bytes"));
                }
                Ok((response, length))
            })
            .await?;
            let mut remaining = self.config.response_bytes;
            let stream = response.bytes_stream().map(move |item| {
                let bytes = item.map_err(|_| std::io::Error::other("HTTP body failed"))?;
                if bytes.len() as u64 > remaining {
                    return Err(std::io::Error::other("HTTP response limit exceeded"));
                }
                remaining -= bytes.len() as u64;
                Ok(bytes)
            });
            let reader = CancelledReader {
                reader: Box::new(StreamReader::new(Box::pin(stream))),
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
        })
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
