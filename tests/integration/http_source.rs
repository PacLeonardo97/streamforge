//! Allowlist and sequential HTTP reader behavior on local controlled servers.
#![cfg(feature = "http")]
use std::{net::SocketAddr, time::Duration};
use streamforge_rs::{
    CancellationToken, Error, Reader, Source, SourceProvider,
    http::{Config, HttpProvider},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
fn config(address: SocketAddr) -> Config {
    Config {
        allowed: vec![address],
        connections: 1,
        response_bytes: 1024,
        timeout: Duration::from_secs(10),
        dns_addresses: 4,
    }
}
async fn read_request_headers(socket: &mut tokio::net::TcpStream) {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = socket.read(&mut chunk).await.unwrap();
        assert!(
            n > 0,
            "client closed before completing HTTP request headers"
        );
        buf.extend_from_slice(&chunk[..n]);
        assert!(
            buf.len() <= 16 * 1024,
            "unexpectedly large test HTTP request"
        );
    }
}
#[tokio::test]
async fn pinned_http_streams_are_sequential_bounded_and_cancelled() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request_headers(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello")
            .await
            .unwrap();
    });
    let provider = HttpProvider::new(config(address)).unwrap();
    let source = Source::Http(format!("http://{address}/fixture").parse().unwrap());
    let cancel = CancellationToken::new();
    let opened = provider.open(&source, &cancel).await.unwrap();
    assert!(!opened.capabilities.seekable);
    assert_eq!(opened.capabilities.length, Some(5));
    assert!(matches!(
        provider.open(&source, &cancel).await,
        Err(Error::Exhausted(_))
    ));
    let Reader::Sequential(mut reader) = opened.reader else {
        panic!("sequential")
    };
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"hello");
    cancel.cancel();
    assert!(reader.read(&mut [0; 1]).await.is_err());
    drop(reader);
    server.await.unwrap();
}
#[tokio::test]
async fn unapproved_destinations_and_redirects_are_rejected() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let source = Source::Http(format!("http://{address}/").parse().unwrap());
    let cancel = CancellationToken::new();
    let mut denied = config(address);
    denied.allowed.clear();
    let provider = HttpProvider::new(denied).unwrap();
    assert!(matches!(
        provider.open(&source, &cancel).await,
        Err(Error::Invalid(_))
    ));
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request_headers(&mut socket).await;
        socket.write_all(b"HTTP/1.1 302 Found\r\nLocation: http://192.0.2.1/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
    });
    let provider = HttpProvider::new(config(address)).unwrap();
    assert!(matches!(
        provider.open(&source, &cancel).await,
        Err(Error::Provider(_))
    ));
    server.await.unwrap();
}
