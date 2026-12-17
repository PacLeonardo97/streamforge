//! Regression: Windows CI job 154760204294 failed `prolonged_webrtc_cancellation_and_resume`
//! with `Io(Os { code: 10013, kind: PermissionDenied })` when `SocketPair::bind_observed`
//! reserved an even ephemeral RTP port whose adjacent odd RTCP port fell in a Windows-excluded
//! UDP port range (WSAEACCES 10013).
//!
//! Expected behavior:
//! - `SocketPair::bind_observed` retries when reserving the adjacent odd RTCP port fails with
//!   `AddrInUse` or `PermissionDenied`, while retaining exclusive even/odd loopback reservations
//!   and releasing all rejected candidate handles cleanly.
//! - Repeated concurrent allocations and teardown never leak observed socket handles or collide.

use std::{collections::HashSet, net::Ipv4Addr};

use streamforge_rs::rtp::transport::{ResourceObserver, SocketPair};
use tokio::net::UdpSocket;

#[tokio::test]
async fn socket_pair_allocation_survives_adjacent_port_contention_without_leaks() {
    let observer = ResourceObserver::new();

    // Occupy several odd loopback ports to force adjacent RTCP retries on real OS sockets.
    let mut blockers = Vec::new();
    for _ in 0..24 {
        let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = sock.local_addr().unwrap().port();
        if port % 2 == 1 {
            blockers.push(sock);
        }
    }

    let mut pairs = Vec::new();
    let mut ports = HashSet::new();
    for _ in 0..16 {
        let pair = SocketPair::bind_observed(observer.clone())
            .await
            .expect("adjacent RTP/RTCP allocation must succeed under port contention");
        let rtp = pair.rtp_addr().unwrap();
        let rtcp = pair.rtcp_addr().unwrap();
        assert!(rtp.ip().is_loopback());
        assert!(rtcp.ip().is_loopback());
        assert_eq!(rtp.port() % 2, 0);
        assert_eq!(rtcp.port(), rtp.port() + 1);
        assert!(ports.insert(rtp.port()), "duplicate RTP port allocated");
        assert!(ports.insert(rtcp.port()), "duplicate RTCP port allocated");
        pairs.push(pair);
    }

    let active = observer.snapshot();
    assert_eq!(active.owned_socket_handles, 32);
    assert_eq!(active.bound, active.released + 32);
    assert_eq!(active.transferred, 0);

    drop(pairs);
    drop(blockers);

    let after = observer.snapshot();
    assert_eq!(after.owned_socket_handles, 0);
    assert_eq!(after.bound, after.released);
    assert_eq!(after.transferred, 0);
}
