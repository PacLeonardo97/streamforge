//! Shared, immutable torrent destination authorization. No application rules.
use std::{
    collections::BTreeSet,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// The actual transport and purpose of a socket operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Traffic {
    PeerTcp,
    PeerUtp,
    TrackerHttp,
    TrackerHttps,
    TrackerUdp,
    Dht,
}
/// A finite numeric exception, scoped to a port and traffic purpose.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Destination {
    pub address: SocketAddr,
    pub traffic: Traffic,
}
impl Destination {
    pub fn new(address: SocketAddr, traffic: Traffic) -> Self {
        Self { address, traffic }
    }
}
/// A DNS result is untrusted until every returned endpoint is authorized.
pub type ResolveFuture<'a> = Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'a>>;
/// Explicit resolver seam for deterministic rebinding/failure tests.
pub trait Resolver: Send + Sync {
    fn resolve<'a>(&'a self, host: &'a str, port: u16, maximum: usize) -> ResolveFuture<'a>;
}
struct SystemResolver;
impl Resolver for SystemResolver {
    fn resolve<'a>(&'a self, host: &'a str, port: u16, maximum: usize) -> ResolveFuture<'a> {
        Box::pin(async move {
            Ok(tokio::net::lookup_host((host, port))
                .await?
                .take(maximum + 1)
                .collect())
        })
    }
}
/// Shared authorization for all connect/send boundaries. Immutable after creation.
/// Public mode permits conservative public unicast only; pinned mode permits only
/// the finite exceptions. No environment variable or implicit local-network bypass.
#[derive(Clone)]
pub struct NetworkPolicy {
    public: bool,
    pinned: BTreeSet<Destination>,
    resolver: Arc<dyn Resolver>,
}
impl std::fmt::Debug for NetworkPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetworkPolicy")
            .field("public", &self.public)
            .field("exception_count", &self.pinned.len())
            .finish_non_exhaustive()
    }
}
impl Default for NetworkPolicy {
    fn default() -> Self {
        Self::public_internet()
    }
}
impl NetworkPolicy {
    pub fn public_internet() -> Self {
        Self {
            public: true,
            pinned: BTreeSet::new(),
            resolver: Arc::new(SystemResolver),
        }
    }
    pub fn pinned(destinations: impl IntoIterator<Item = Destination>) -> io::Result<Self> {
        let mut policy = Self::public_internet();
        policy.public = false;
        policy.with_exceptions(destinations)
    }
    pub fn with_exceptions(
        mut self,
        destinations: impl IntoIterator<Item = Destination>,
    ) -> io::Result<Self> {
        for item in destinations {
            if self.pinned.len() >= 1024 || !usable(item.address) {
                return Err(invalid());
            }
            self.pinned.insert(item);
        }
        Ok(self)
    }
    pub fn with_resolver(mut self, resolver: Arc<dyn Resolver>) -> Self {
        self.resolver = resolver;
        self
    }
    /// Recheck the exact numeric endpoint immediately before I/O.
    pub fn authorize(&self, address: SocketAddr, traffic: Traffic) -> io::Result<()> {
        if usable(address)
            && (self.pinned.contains(&Destination::new(address, traffic))
                || (self.public && public_unicast(address.ip())))
        {
            Ok(())
        } else {
            Err(denied())
        }
    }
    /// Resolve once; callers must connect to these numeric endpoints, never
    /// re-resolve the name through a different client/connector.
    pub async fn resolve(
        &self,
        host: &str,
        port: u16,
        traffic: Traffic,
        cancel: &CancellationToken,
    ) -> io::Result<Vec<SocketAddr>> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if host.is_empty() || host.len() > 253 || port == 0 {
            return Err(invalid());
        }
        let host = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        let addresses = if let Ok(ip) = host.parse::<IpAddr>() {
            vec![SocketAddr::new(ip, port)]
        } else {
            tokio::select! { biased;
                _=cancel.cancelled()=>return Err(cancelled()),
                result=tokio::time::timeout(Duration::from_secs(5),self.resolver.resolve(host,port,32))=>
                    result.map_err(|_|io::Error::new(io::ErrorKind::TimedOut,"torrent DNS deadline exceeded"))?.map_err(|_|io::Error::other("torrent DNS resolution failed"))?
            }
        };
        if addresses.is_empty() || addresses.len() > 32 {
            return Err(invalid());
        }
        for address in &addresses {
            // A resolver cannot smuggle a different destination port.
            if address.port() != port {
                return Err(denied());
            }
            self.authorize(*address, traffic)?;
        }
        Ok(addresses)
    }
    pub async fn resolve_endpoint(
        &self,
        endpoint: &str,
        traffic: Traffic,
        cancel: &CancellationToken,
    ) -> io::Result<Vec<SocketAddr>> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if let Ok(address) = endpoint.parse::<SocketAddr>() {
            self.authorize(address, traffic)?;
            return Ok(vec![address]);
        }
        let (host, port) = endpoint.rsplit_once(':').ok_or_else(invalid)?;
        self.resolve(host, port.parse().map_err(|_| invalid())?, traffic, cancel)
            .await
    }
}
pub fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "torrent destination denied by policy",
    )
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid torrent destination policy input",
    )
}
fn cancelled() -> io::Error {
    io::Error::new(
        io::ErrorKind::Interrupted,
        "torrent destination resolution cancelled",
    )
}
fn usable(a: SocketAddr) -> bool {
    a.port() != 0
        && !a.ip().is_unspecified()
        && !a.ip().is_multicast()
        && match a {
            SocketAddr::V4(a) => !a.ip().is_broadcast(),
            SocketAddr::V6(a) => {
                a.scope_id() == 0 && a.flowinfo() == 0 && a.ip().to_ipv4_mapped().is_none()
            }
        }
}
/// Conservative public-unicast classification; special-purpose exceptions are
/// deliberately denied too. Used by checkpoint admission and live transports.
pub fn public_unicast(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            a > 0
                && a < 224
                && a != 10
                && a != 127
                && !(a == 100 && (64..=127).contains(&b))
                && !(a == 169 && b == 254)
                && !(a == 172 && (16..=31).contains(&b))
                && !(a == 192
                    && (b == 168
                        || (b == 0 && (c == 0 || c == 2))
                        || (b == 31 && c == 196)
                        || (b == 52 && c == 193)
                        || (b == 88 && c == 99)
                        || (b == 175 && c == 48)))
                && !(a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                && !(a == 203 && b == 0 && c == 113)
        }
        IpAddr::V6(ip) => {
            let s = ip.segments();
            s[0] & 0xe000 == 0x2000
                && !(s[0] == 0x2001 && (s[1] < 0x0200 || s[1] == 0x0db8))
                && s[0] != 0x2002
                && !(s[0] == 0x2620 && s[1] == 0x004f && s[2] == 0x8000)
                && !(s[0] == 0x3fff && s[1] & 0xf000 == 0)
        }
    }
}
