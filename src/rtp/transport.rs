//! Owned UDP transport with adjacent RTP and RTCP ports.

use crate::core::{Error, Result};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::net::UdpSocket;

/// Ownership counters for one explicitly shared observation scope.
///
/// These count StreamForge-owned socket handles, not process file descriptors,
/// kernel socket liveness or all application sockets. Concurrent snapshots may
/// observe transitions between individual counter updates. Totals saturate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceSnapshot {
    /// Socket handles currently retained by observed StreamForge transports.
    pub owned_socket_handles: u64,
    /// Successful binds, including candidate sockets discarded during allocation.
    pub bound: u64,
    /// Owned handles dropped without transfer to the consumer.
    pub released: u64,
    /// Handles transferred to consumers, which may still own bound sockets.
    pub transferred: u64,
}

#[derive(Debug, Default)]
struct Counters {
    owned: AtomicU64,
    bound: AtomicU64,
    released: AtomicU64,
    transferred: AtomicU64,
}

/// Cloneable bounded observation scope without global registries or tasks.
#[derive(Clone, Debug, Default)]
pub struct ResourceObserver(Arc<Counters>);

impl ResourceObserver {
    /// Create an independent, initially empty ownership scope.
    pub fn new() -> Self {
        Self::default()
    }

    /// Read scalar ownership counters. This is not a kernel resource census.
    pub fn snapshot(&self) -> ResourceSnapshot {
        ResourceSnapshot {
            owned_socket_handles: self.0.owned.load(Ordering::Relaxed),
            bound: self.0.bound.load(Ordering::Relaxed),
            released: self.0.released.load(Ordering::Relaxed),
            transferred: self.0.transferred.load(Ordering::Relaxed),
        }
    }
}

fn increment(counter: &AtomicU64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

struct HandleGuard {
    observer: ResourceObserver,
    transferred: bool,
}
impl HandleGuard {
    fn new(observer: ResourceObserver) -> Self {
        increment(&observer.0.bound);
        increment(&observer.0.owned);
        Self {
            observer,
            transferred: false,
        }
    }
}
impl Drop for HandleGuard {
    fn drop(&mut self) {
        let counters = &self.observer.0;
        let _ = counters
            .owned
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                Some(value.saturating_sub(1))
            });
        increment(if self.transferred {
            &counters.transferred
        } else {
            &counters.released
        });
    }
}

#[derive(Debug)]
struct OwnedSocket {
    socket: UdpSocket,
    guard: HandleGuard,
}
impl std::fmt::Debug for HandleGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandleGuard")
            .field("transferred", &self.transferred)
            .finish_non_exhaustive()
    }
}
impl OwnedSocket {
    async fn bind(address: SocketAddrV4, observer: ResourceObserver) -> std::io::Result<Self> {
        let socket = UdpSocket::bind(address).await?;
        Ok(Self {
            socket,
            guard: HandleGuard::new(observer),
        })
    }
    fn into_socket(self) -> UdpSocket {
        let Self { socket, mut guard } = self;
        guard.transferred = true;
        drop(guard);
        socket
    }
}

/// An exclusively owned loopback RTP/RTCP socket pair.
///
/// Both sockets remain bound for the lifetime of this value.
/// Dropping the pair closes its owned sockets. Released addresses may immediately
/// be acquired by unrelated operations; no reservation survives the drop.
#[derive(Debug)]
pub struct SocketPair {
    rtp: OwnedSocket,
    rtcp: OwnedSocket,
}

fn is_retryable_adjacent_bind_error(error: &std::io::Error) -> bool {
    // Windows returns WSAEACCES (OS error 10013 / PermissionDenied) when binding
    // a specific UDP port that falls inside an excluded/reserved port range (e.g.,
    // Hyper-V / WinNAT) or is exclusively owned by another process.
    matches!(
        error.kind(),
        std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
    )
}

impl SocketPair {
    /// Bind an even RTP port and reserve the adjacent odd RTCP port.
    ///
    /// Returns an I/O error or resource exhaustion when a pair cannot
    /// be allocated within the bounded number of attempts.
    pub async fn bind() -> Result<Self> {
        Self::bind_observed(ResourceObserver::new()).await
    }

    /// Bind a pair and account for actual socket ownership in the given scope.
    /// Failed binds do not count; successfully bound rejected candidates do.
    /// Dropping a pending bind future releases any handles it already owns.
    /// Returns the same allocation and I/O errors as [`Self::bind`].
    pub async fn bind_observed(observer: ResourceObserver) -> Result<Self> {
        const ATTEMPTS: usize = 128;
        Self::bind_with(observer, ATTEMPTS, OwnedSocket::bind).await
    }

    async fn bind_with<B, Fut>(
        observer: ResourceObserver,
        attempts: usize,
        mut binder: B,
    ) -> Result<Self>
    where
        B: FnMut(SocketAddrV4, ResourceObserver) -> Fut,
        Fut: std::future::Future<Output = std::io::Result<OwnedSocket>>,
    {
        const MAX_HELD_CANDIDATES: usize = 32;
        // Retain a bounded set of rejected RTP candidates for the duration of the loop
        // so the OS does not immediately re-issue the exact same boundary port whose
        // adjacent odd port is occupied or excluded.
        let mut rejected = Vec::with_capacity(MAX_HELD_CANDIDATES.min(attempts));

        for _ in 0..attempts {
            let rtp = binder(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0), observer.clone()).await?;

            let port = rtp.socket.local_addr()?.port();

            if port % 2 != 0 {
                if rejected.len() == MAX_HELD_CANDIDATES {
                    rejected.remove(0);
                }
                rejected.push(rtp);
                continue;
            }

            let Some(rtcp_port) = port.checked_add(1) else {
                if rejected.len() == MAX_HELD_CANDIDATES {
                    rejected.remove(0);
                }
                rejected.push(rtp);
                continue;
            };

            let rtcp = match binder(
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, rtcp_port),
                observer.clone(),
            )
            .await
            {
                Ok(socket) => socket,
                Err(error) if is_retryable_adjacent_bind_error(&error) => {
                    if rejected.len() == MAX_HELD_CANDIDATES {
                        rejected.remove(0);
                    }
                    rejected.push(rtp);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };

            drop(rejected);
            return Ok(Self { rtp, rtcp });
        }

        drop(rejected);
        Err(Error::Exhausted("RTP socket pairs"))
    }

    /// Clone the scope used by both owned sockets and allocation candidates.
    pub fn resources(&self) -> ResourceObserver {
        self.rtp.guard.observer.clone()
    }

    /// Return the bound RTP destination.
    pub fn rtp_addr(&self) -> Result<SocketAddr> {
        Ok(self.rtp.socket.local_addr()?)
    }

    /// Return the bound RTCP destination.
    pub fn rtcp_addr(&self) -> Result<SocketAddr> {
        Ok(self.rtcp.socket.local_addr()?)
    }

    /// Borrow the owned RTP socket.
    pub fn rtp(&self) -> &UdpSocket {
        &self.rtp.socket
    }

    /// Borrow the owned RTCP socket.
    pub fn rtcp(&self) -> &UdpSocket {
        &self.rtcp.socket
    }

    /// Transfer ownership of both sockets to the consumer.
    /// The observation scope records transfers, not socket closures. Subsequent
    /// native socket lifetime is controlled by the consumer and is not observed.
    pub fn into_sockets(self) -> (UdpSocket, UdpSocket) {
        (self.rtp.into_socket(), self.rtcp.into_socket())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashSet, time::Duration};

    #[tokio::test]
    async fn unsuccessful_bind_does_not_count_a_handle() {
        let resources = ResourceObserver::new();
        let occupied = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(address) = occupied.local_addr().unwrap() else {
            panic!("expected IPv4 loopback");
        };
        assert!(OwnedSocket::bind(address, resources.clone()).await.is_err());
        assert_eq!(resources.snapshot(), ResourceSnapshot::default());
    }

    #[tokio::test]
    async fn reserves_adjacent_loopback_ports() {
        let pair = SocketPair::bind().await.unwrap();

        let rtp = pair.rtp_addr().unwrap();
        let rtcp = pair.rtcp_addr().unwrap();

        assert!(rtp.ip().is_loopback());
        assert!(rtcp.ip().is_loopback());
        assert_eq!(rtcp.port(), rtp.port() + 1);
        assert_eq!(rtp.port() % 2, 0);
        assert_eq!(rtcp.port() % 2, 1);

        assert!(UdpSocket::bind(rtp).await.is_err());
        assert!(UdpSocket::bind(rtcp).await.is_err());
    }

    #[tokio::test]
    async fn simultaneous_pairs_do_not_overlap() {
        let mut pairs = Vec::new();
        let mut addresses = HashSet::new();

        for _ in 0..16 {
            let pair = SocketPair::bind().await.unwrap();

            assert_eq!(pair.rtp_addr().unwrap().port() % 2, 0);
            assert_eq!(pair.rtcp_addr().unwrap().port() % 2, 1);
            assert!(addresses.insert(pair.rtp_addr().unwrap()));
            assert!(addresses.insert(pair.rtcp_addr().unwrap()));

            pairs.push(pair);
        }

        assert_eq!(addresses.len(), 32);
        assert_eq!(pairs.len(), 16);
    }

    #[tokio::test]
    async fn receives_rtp_and_rtcp_independently() {
        let pair = SocketPair::bind().await.unwrap();

        let sender = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();

        sender
            .send_to(b"rtp", pair.rtp_addr().unwrap())
            .await
            .unwrap();

        sender
            .send_to(b"rtcp", pair.rtcp_addr().unwrap())
            .await
            .unwrap();

        let mut buffer = [0u8; 16];

        let count = tokio::time::timeout(Duration::from_secs(2), pair.rtp().recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(&buffer[..count], b"rtp");

        let count = tokio::time::timeout(Duration::from_secs(2), pair.rtcp().recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(&buffer[..count], b"rtcp");
    }

    #[tokio::test]
    async fn dropping_pair_releases_both_ports() {
        let resources = ResourceObserver::new();
        let pair = SocketPair::bind_observed(resources.clone()).await.unwrap();
        for address in [pair.rtp_addr().unwrap(), pair.rtcp_addr().unwrap()] {
            assert_eq!(
                UdpSocket::bind(address).await.unwrap_err().kind(),
                std::io::ErrorKind::AddrInUse
            );
        }
        assert_eq!(resources.snapshot().owned_socket_handles, 2);
        drop(pair);
        let released = resources.snapshot();
        assert_eq!(released.owned_socket_handles, 0);
        assert_eq!(released.bound, released.released);
        assert_eq!(released.transferred, 0);
        // Reclaiming these ephemeral addresses is not a valid release check:
        // other concurrent allocators may already own them.
    }

    #[tokio::test]
    async fn ownership_transfer_preserves_reservations() {
        let pair = SocketPair::bind().await.unwrap();

        let rtp_addr = pair.rtp_addr().unwrap();
        let rtcp_addr = pair.rtcp_addr().unwrap();

        let (rtp, rtcp) = pair.into_sockets();

        assert_eq!(rtp.local_addr().unwrap(), rtp_addr);
        assert_eq!(rtcp.local_addr().unwrap(), rtcp_addr);

        assert!(UdpSocket::bind(rtp_addr).await.is_err());
        assert!(UdpSocket::bind(rtcp_addr).await.is_err());
    }

    #[tokio::test]
    async fn retries_adjacent_rtcp_permission_denied_and_releases_rejected_candidates() {
        let resources = ResourceObserver::new();
        let mut injected_permission_denied = 0usize;

        let pair = SocketPair::bind_with(resources.clone(), 128, |address, observer| {
            let deny_adjacent = address.port() != 0 && injected_permission_denied < 2;
            if deny_adjacent {
                injected_permission_denied += 1;
            }
            async move {
                if deny_adjacent {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "simulated Windows excluded UDP port range (WSAEACCES 10013)",
                    ));
                }
                OwnedSocket::bind(address, observer).await
            }
        })
        .await
        .expect("pair allocation must retry when adjacent RTCP port returns PermissionDenied");

        assert_eq!(injected_permission_denied, 2);
        let rtp = pair.rtp_addr().unwrap();
        let rtcp = pair.rtcp_addr().unwrap();
        assert_eq!(rtp.port() % 2, 0);
        assert_eq!(rtcp.port(), rtp.port() + 1);

        let active = resources.snapshot();
        assert_eq!(active.owned_socket_handles, 2);
        assert!(active.released >= 2);
        assert_eq!(active.bound, active.released + 2);

        drop(pair);
        let released = resources.snapshot();
        assert_eq!(released.owned_socket_handles, 0);
        assert_eq!(released.bound, released.released);
        assert_eq!(released.transferred, 0);
    }

    #[tokio::test]
    async fn exhaustion_under_repeated_adjacent_permission_denied_releases_all_handles() {
        let resources = ResourceObserver::new();
        let mut rtcp_attempts = 0usize;

        let err = SocketPair::bind_with(resources.clone(), 12, |address, observer| {
            let is_rtcp = address.port() != 0;
            if is_rtcp {
                rtcp_attempts += 1;
            }
            let kind = if rtcp_attempts.is_multiple_of(2) {
                std::io::ErrorKind::AddrInUse
            } else {
                std::io::ErrorKind::PermissionDenied
            };
            async move {
                if is_rtcp {
                    return Err(std::io::Error::new(kind, "simulated adjacent port denial"));
                }
                OwnedSocket::bind(address, observer).await
            }
        })
        .await
        .expect_err("bounded retry loop must report exhaustion");

        assert!(matches!(err, Error::Exhausted("RTP socket pairs")));
        let snap = resources.snapshot();
        assert_eq!(snap.owned_socket_handles, 0);
        assert_eq!(snap.bound, snap.released);
        assert_eq!(snap.bound, 12);
    }

    #[tokio::test]
    async fn non_retryable_adjacent_error_fails_immediately_and_releases_rtp_candidate() {
        let resources = ResourceObserver::new();
        let mut rtcp_attempts = 0usize;

        let err = SocketPair::bind_with(resources.clone(), 128, |address, observer| {
            let is_rtcp = address.port() != 0;
            if is_rtcp {
                rtcp_attempts += 1;
            }
            async move {
                if is_rtcp {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AddrNotAvailable,
                        "non-retryable bind error",
                    ));
                }
                OwnedSocket::bind(address, observer).await
            }
        })
        .await
        .expect_err("non-retryable error must fail immediately");

        assert_eq!(rtcp_attempts, 1);
        assert!(matches!(
            err,
            Error::Io(ref io) if io.kind() == std::io::ErrorKind::AddrNotAvailable
        ));
        let snap = resources.snapshot();
        assert_eq!(snap.owned_socket_handles, 0);
        assert_eq!(snap.bound, snap.released);
    }

    #[tokio::test]
    async fn initial_ephemeral_bind_permission_denied_fails_without_retry() {
        let resources = ResourceObserver::new();
        let mut calls = 0usize;

        let err = SocketPair::bind_with(resources.clone(), 128, |_address, _observer| {
            calls += 1;
            async {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "ephemeral bind forbidden",
                ))
            }
        })
        .await
        .expect_err("PermissionDenied on ephemeral 127.0.0.1:0 bind must not retry");

        assert_eq!(calls, 1);
        assert!(matches!(
            err,
            Error::Io(ref io) if io.kind() == std::io::ErrorKind::PermissionDenied
        ));
        assert_eq!(resources.snapshot(), ResourceSnapshot::default());
    }
}
