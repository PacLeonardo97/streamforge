//! Report: Windows DHT bootstrap fixture panicked on recv_from ConnectionReset
//! (WSAECONNRESET 10054) after a reply to a departed backend UDP socket.
//! Expected: bounded peer-unreachable events preserve later queries and cleanup;
//! unrelated I/O failures remain errors. Inject the portable error kind because
//! native Windows ICMP delivery cannot be reproduced deterministically on macOS.
#[path = "../fixtures/dht_udp.rs"]
mod dht_udp;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use streamforge_rs::CancellationToken;
use tokio::{net::UdpSocket, sync::mpsc};

#[tokio::test]
async fn peer_unreachable_events_allow_later_real_dht_query_and_cleanup() {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let queries = Arc::new(AtomicUsize::new(0));
    let advisory = Arc::new(AtomicUsize::new(0));
    let (inject, injected) = mpsc::channel(8);
    inject
        .send(io::Error::from(io::ErrorKind::ConnectionReset))
        .await
        .unwrap();
    inject
        .send(io::Error::from(io::ErrorKind::ConnectionRefused))
        .await
        .unwrap();
    let task = tokio::spawn(dht_udp::serve(
        socket,
        queries.clone(),
        advisory.clone(),
        cancel.clone(),
        injected,
    ));
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client
        .send_to(
            b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe",
            address,
        )
        .await
        .unwrap();
    let mut reply = [0; 2048];
    let (length, peer) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut reply))
        .await
        .expect("DHT fixture continues after peer-unreachable events")
        .unwrap();
    assert_eq!(peer, address);
    assert!(reply[..length].windows(7).any(|part| part == b"1:t2:aa"));
    assert_eq!(queries.load(Ordering::Relaxed), 1);
    assert_eq!(advisory.load(Ordering::Relaxed), 2);
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // Joining completes the task that exclusively owns the native socket and
    // fault receiver. Do not assume another process cannot reuse its old port.
    assert!(inject.is_closed());
}

#[tokio::test]
async fn unexpected_udp_errors_remain_failures() {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (inject, injected) = mpsc::channel(8);
    inject
        .send(io::Error::from(io::ErrorKind::InvalidData))
        .await
        .unwrap();
    let task = tokio::spawn(dht_udp::serve(
        socket,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        CancellationToken::new(),
        injected,
    ));
    let result = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
}

#[tokio::test]
async fn advisory_flood_is_bounded_and_cancellation_has_priority() {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let advisory = Arc::new(AtomicUsize::new(0));
    let (inject, injected) = mpsc::channel(8);
    let task = tokio::spawn(dht_udp::serve(
        socket,
        Arc::new(AtomicUsize::new(0)),
        advisory.clone(),
        CancellationToken::new(),
        injected,
    ));
    for _ in 0..65 {
        inject
            .send(io::Error::from(io::ErrorKind::ConnectionReset))
            .await
            .unwrap();
    }
    let error = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert_eq!(advisory.load(Ordering::Relaxed), 64);

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let advisory = Arc::new(AtomicUsize::new(0));
    let (inject, injected) = mpsc::channel(8);
    inject
        .send(io::Error::from(io::ErrorKind::ConnectionReset))
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(1),
        dht_udp::serve(
            socket,
            Arc::new(AtomicUsize::new(0)),
            advisory.clone(),
            cancel,
            injected,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(advisory.load(Ordering::Relaxed), 0);
}
