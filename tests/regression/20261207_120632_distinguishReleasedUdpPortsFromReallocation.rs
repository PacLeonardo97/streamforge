//! Report: Linux CI `dropping_output_releases_all_ports` failed with AddrInUse
//! after dropping an RTP output. Expected: StreamForge relinquishes its owned
//! sockets; it cannot reserve the released addresses for a subsequent caller.
//! Reproduction: a coordinated independent owner acquires a released port before
//! the old cleanup assertion attempts to bind it. No sleep or allocation retry.
//! This is a deterministic counterexample to the old test assumption, not proof
//! of which external owner acquired the address on the historical CI runner.
use streamforge_rs::rtp::transport::{ResourceObserver, SocketPair};

#[tokio::test]
async fn released_socket_ownership_does_not_reserve_address_for_future_rebind() {
    let observer = ResourceObserver::new();
    let pair = SocketPair::bind_observed(observer.clone()).await.unwrap();
    let address = pair.rtp_addr().unwrap();
    assert_eq!(
        std::net::UdpSocket::bind(address).unwrap_err().kind(),
        std::io::ErrorKind::AddrInUse
    );
    drop(pair);
    let successor = std::net::UdpSocket::bind(address).unwrap();
    assert_eq!(successor.local_addr().unwrap(), address);
    // Another owner legitimately holds the address after our handles closed.
    // Rebinding fails without implying a StreamForge handle leak.
    assert_eq!(
        std::net::UdpSocket::bind(address).unwrap_err().kind(),
        std::io::ErrorKind::AddrInUse
    );
    let snapshot = observer.snapshot();
    assert_eq!(snapshot.owned_socket_handles, 0);
    assert_eq!(snapshot.bound, snapshot.released);
    assert_eq!(snapshot.transferred, 0);
    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.send_to(b"successor", address).unwrap();
    successor.set_nonblocking(true).unwrap();
    let successor = tokio::net::UdpSocket::from_std(successor).unwrap();
    let mut bytes = [0; 32];
    let count = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        successor.recv(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&bytes[..count], b"successor");
    assert_eq!(observer.snapshot(), snapshot);
}
