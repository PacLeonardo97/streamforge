//! Symptom: the Soundbar consumer cleanup test once connected successfully after
//! awaited Bridge::shutdown during the concurrent all-targets suite (2026-12-05).
//! Expected: owned listener and stalled accepted sockets are closed before return.
//! Conditions: local legal fixture, one completed range and one incomplete request.
//! The original intermittent failure has not been deterministically reproduced;
//! this test checks the strongest local ownership contract without claiming a fix.
use std::{sync::Arc, time::Duration};
use streamforge_rs::torrent::http::{Bridge, Config, LocalFile};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[tokio::test]
async fn joined_range_bridge_closes_listener_and_stalled_requests() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("owned-source.bin");
    tokio::fs::write(&file, b"legal deterministic fixture")
        .await
        .unwrap();
    for _ in 0..16 {
        let source = Arc::new(LocalFile::open(&file).await.unwrap());
        let bridge = Bridge::start(
            source,
            Config {
                connections: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let url: url::Url = bridge.url().parse().unwrap();
        let address = format!("127.0.0.1:{}", url.port().unwrap());
        let mut request = TcpStream::connect(&address).await.unwrap();
        request
            .write_all(
                format!(
                    "GET {} HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-3\r\n\r\n",
                    url.path()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), request.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with(b"HTTP/1.1 206"));
        assert!(response.ends_with(b"lega"));
        let mut stalled = TcpStream::connect(&address).await.unwrap();
        stalled.write_all(b"GET /").await.unwrap();
        bridge.shutdown().await.unwrap();
        let mut byte = [0u8; 1];
        let closed = tokio::time::timeout(Duration::from_secs(2), stalled.read(&mut byte))
            .await
            .unwrap();
        assert!(
            matches!(closed, Ok(0) | Err(_)),
            "stalled owned request remained readable after shutdown"
        );
        assert!(
            TcpStream::connect(&address).await.is_err(),
            "listener accepted a connection after joined shutdown"
        );
    }
    assert_eq!(
        tokio::fs::read(&file).await.unwrap(),
        b"legal deterministic fixture"
    );
}
