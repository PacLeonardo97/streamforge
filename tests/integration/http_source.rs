//! Allowlist and sequential HTTP reader behavior on local controlled servers.
#![cfg(feature = "http")]
use std::{
    io::SeekFrom,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use streamforge_rs::{
    CancellationToken, Error, Reader, Source, SourceProvider,
    http::{Config, HttpProvider},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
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

async fn read_request_text(socket: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = socket.read(&mut chunk).await.unwrap();
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        assert!(buf.len() <= 16 * 1024);
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn parse_range_start(req: &str) -> Option<usize> {
    for line in req.lines() {
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("range")
            && let Some(rest) = v.trim().strip_prefix("bytes=")
            && let Some((start, _)) = rest.split_once('-')
        {
            return start.trim().parse().ok();
        }
    }
    None
}

fn header_value<'a>(req: &'a str, name: &str) -> Option<&'a str> {
    for line in req.lines() {
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case(name)
        {
            return Some(v.trim());
        }
    }
    None
}

#[tokio::test]
async fn range_capable_http_server_provides_seekable_reader_with_if_range_validation() {
    let payload = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let if_range_seen = Arc::new(AtomicUsize::new(0));
    let if_range_seen_srv = Arc::clone(&if_range_seen);

    let server = tokio::spawn(async move {
        let payload = payload.as_slice();
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let if_range_seen_srv = Arc::clone(&if_range_seen_srv);
            tokio::spawn(async move {
                while let Some(req) = read_request_text(&mut socket).await {
                    if header_value(&req, "if-range") == Some("\"v1\"") {
                        if_range_seen_srv.fetch_add(1, Ordering::Relaxed);
                    }
                    let start = parse_range_start(&req).unwrap_or(0);
                    if start >= payload.len() {
                        let resp = format!(
                            "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{}\r\nContent-Length: 0\r\n\r\n",
                            payload.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                        continue;
                    }
                    let slice = &payload[start..];
                    let end = payload.len() - 1;
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\n\r\n",
                        payload.len(),
                        slice.len()
                    );
                    if socket.write_all(header.as_bytes()).await.is_err() {
                        break;
                    }
                    if socket.write_all(slice).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let provider = HttpProvider::new(config(address)).unwrap();
    let source = Source::Http(format!("http://{address}/media.bin").parse().unwrap());
    let cancel = CancellationToken::new();
    let opened = provider.open(&source, &cancel).await.unwrap();
    assert!(opened.capabilities.seekable);
    assert_eq!(opened.capabilities.length, Some(payload.len() as u64));

    let Reader::Seekable(mut reader) = opened.reader else {
        panic!("expected seekable HTTP reader");
    };

    // Read initial 4 bytes from offset 0 without an extra request.
    let mut head = [0u8; 4];
    reader.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"0123");

    // Seek forward to offset 10.
    assert_eq!(reader.seek(SeekFrom::Start(10)).await.unwrap(), 10);
    let mut mid = [0u8; 4];
    reader.read_exact(&mut mid).await.unwrap();
    assert_eq!(&mid, b"abcd");

    // Seek relative backwards and from end.
    assert_eq!(reader.seek(SeekFrom::Current(-6)).await.unwrap(), 8);
    let mut back = [0u8; 2];
    reader.read_exact(&mut back).await.unwrap();
    assert_eq!(&back, b"89");

    assert_eq!(
        reader.seek(SeekFrom::End(-3)).await.unwrap(),
        payload.len() as u64 - 3
    );
    let mut tail = Vec::new();
    reader.read_to_end(&mut tail).await.unwrap();
    assert_eq!(tail, b"xyz");

    // Seek past EOF returns 0 bytes on read without issuing an invalid request.
    assert_eq!(reader.seek(SeekFrom::Start(1000)).await.unwrap(), 1000);
    assert_eq!(reader.read(&mut head).await.unwrap(), 0);

    // Invalid negative seek returns InvalidInput.
    assert_eq!(
        reader.seek(SeekFrom::End(-1000)).await.unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );

    assert!(if_range_seen.load(Ordering::Relaxed) >= 2);
    assert!(provider.pool_stats().hits >= 2);

    // Cancellation during seek/read returns Interrupted.
    cancel.cancel();
    assert_eq!(
        reader.seek(SeekFrom::Start(0)).await.unwrap_err().kind(),
        std::io::ErrorKind::Interrupted
    );
    drop(reader);
    server.abort();
}

#[tokio::test]
async fn range_reader_rejects_mutated_resource_and_etag_mismatch() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let count_srv = Arc::clone(&count);

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let count_srv = Arc::clone(&count_srv);
            tokio::spawn(async move {
                while read_request_text(&mut socket).await.is_some() {
                    let n = count_srv.fetch_add(1, Ordering::Relaxed);
                    if n == 0 {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes 0-9/10\r\nContent-Length: 10\r\n\r\n0123456789",
                            )
                            .await;
                    } else {
                        // Simulate resource mutation: ETag changed to "v2".
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nETag: \"v2\"\r\nContent-Range: bytes 5-9/10\r\nContent-Length: 5\r\n\r\nXXXXX",
                            )
                            .await;
                    }
                }
            });
        }
    });

    let provider = HttpProvider::new(config(address)).unwrap();
    let source = Source::Http(format!("http://{address}/mutating").parse().unwrap());
    let cancel = CancellationToken::new();
    let opened = provider.open(&source, &cancel).await.unwrap();
    let Reader::Seekable(mut reader) = opened.reader else {
        panic!("expected seekable reader");
    };
    reader.seek(SeekFrom::Start(5)).await.unwrap();
    let mut buf = [0u8; 5];
    let err = reader.read(&mut buf).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    drop(reader);
    server.abort();
}

#[tokio::test]
async fn http_pool_reuses_pinned_client_and_never_bypasses_allowlist() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let other_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let denied_address = other_listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_srv = Arc::clone(&accepted);

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            accepted_srv.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                while read_request_text(&mut socket).await.is_some() {
                    let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
                    if socket.write_all(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let provider = HttpProvider::new(config(address)).unwrap();
    let allowed_src = Source::Http(format!("http://{address}/ping").parse().unwrap());
    let denied_src = Source::Http(format!("http://{denied_address}/ping").parse().unwrap());
    let cancel = CancellationToken::new();

    for _ in 0..3 {
        let opened = provider.open(&allowed_src, &cancel).await.unwrap();
        let Reader::Sequential(mut reader) = opened.reader else {
            panic!("expected sequential");
        };
        let mut body = Vec::new();
        reader.read_to_end(&mut body).await.unwrap();
        assert_eq!(body, b"ok");
    }

    let stats = provider.pool_stats();
    assert_eq!(stats.cached_clients, 1);
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.hits, 2);
    // Keep-alive reused the single TCP connection across all 3 requests.
    assert_eq!(accepted.load(Ordering::Relaxed), 1);

    // Unauthorized destination is strictly rejected even with a warm pool.
    assert!(matches!(
        provider.open(&denied_src, &cancel).await,
        Err(Error::Invalid(_))
    ));

    provider.invalidate_pool();
    assert_eq!(provider.pool_stats().cached_clients, 0);

    drop(other_listener);
    server.abort();
}

#[tokio::test]
async fn range_without_strong_validator_or_with_weak_etag_falls_back_to_sequential() {
    for (label, extra_header) in [
        ("missing-validator", ""),
        ("weak-etag", "ETag: W/\"weak1\"\r\n"),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let extra = extra_header.to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_request_text(&mut socket).await;
            let resp = format!(
                "HTTP/1.1 206 Partial Content\r\n{extra}Content-Range: bytes 0-4/5\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
        });

        let provider = HttpProvider::new(config(address)).unwrap();
        let src = Source::Http(format!("http://{address}/{label}").parse().unwrap());
        let cancel = CancellationToken::new();
        let opened = provider.open(&src, &cancel).await.unwrap();
        assert!(
            !opened.capabilities.seekable,
            "case {label} must not advertise seekable"
        );
        assert_eq!(opened.capabilities.length, Some(5));
        let Reader::Sequential(mut reader) = opened.reader else {
            panic!("case {label} must fall back to sequential");
        };
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"hello");
        server.await.unwrap();
    }
}

#[tokio::test]
async fn range_reader_validates_last_modified_and_rejects_same_size_mutation_or_truncation() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let count_srv = Arc::clone(&count);
    let if_range_hdr = Arc::new(std::sync::Mutex::new(None::<String>));
    let if_range_srv = Arc::clone(&if_range_hdr);

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let count_srv = Arc::clone(&count_srv);
            let if_range_srv = Arc::clone(&if_range_srv);
            tokio::spawn(async move {
                while let Some(req) = read_request_text(&mut socket).await {
                    let n = count_srv.fetch_add(1, Ordering::Relaxed);
                    if n == 0 {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nLast-Modified: Wed, 21 Oct 2025 07:28:00 GMT\r\nContent-Range: bytes 0-9/10\r\nContent-Length: 10\r\n\r\n0123456789",
                            )
                            .await;
                    } else {
                        if let Some(v) = header_value(&req, "if-range") {
                            *if_range_srv.lock().unwrap() = Some(v.to_string());
                        }
                        // Same size (10 bytes), but Last-Modified changed!
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nLast-Modified: Wed, 21 Oct 2025 08:00:00 GMT\r\nContent-Range: bytes 5-9/10\r\nContent-Length: 5\r\n\r\nXXXXX",
                            )
                            .await;
                    }
                }
            });
        }
    });

    let (events, mut rx) = streamforge_rs::Events::channel(16).unwrap();
    let provider = HttpProvider::new(config(address)).unwrap();
    let source = Source::Http(format!("http://{address}/last-mod").parse().unwrap());
    let cancel = CancellationToken::new();
    let opened = provider
        .open_with_events(&source, &events, &cancel)
        .await
        .unwrap();
    assert!(opened.capabilities.seekable);
    let Reader::Seekable(mut reader) = opened.reader else {
        panic!("expected seekable reader with Last-Modified");
    };
    reader.seek(SeekFrom::Start(5)).await.unwrap();
    let mut buf = [0u8; 5];
    let err = reader.read(&mut buf).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        if_range_hdr.lock().unwrap().as_deref(),
        Some("Wed, 21 Oct 2025 07:28:00 GMT")
    );

    // Verify real Started, Seeked, and Buffering events were emitted.
    let mut emitted = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        emitted.push(ev);
    }
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, streamforge_rs::Event::Started))
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, streamforge_rs::Event::Seeked(5)))
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, streamforge_rs::Event::Buffering(_)))
    );

    drop(reader);
    server.abort();
}

#[tokio::test]
async fn range_reader_rejects_premature_truncation_and_200_on_seek() {
    // 1. Server returns 200 OK instead of 206 on seek (resource changed / Range ignored).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let count_srv = Arc::clone(&count);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let count_srv = Arc::clone(&count_srv);
            tokio::spawn(async move {
                while read_request_text(&mut socket).await.is_some() {
                    let n = count_srv.fetch_add(1, Ordering::Relaxed);
                    if n == 0 {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nETag: \"s1\"\r\nContent-Range: bytes 0-9/10\r\nContent-Length: 10\r\n\r\n0123456789",
                            )
                            .await;
                    } else {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n0123456789")
                            .await;
                    }
                }
            });
        }
    });
    let provider = HttpProvider::new(config(address)).unwrap();
    let src = Source::Http(format!("http://{address}/changed").parse().unwrap());
    let cancel = CancellationToken::new();
    let opened = provider.open(&src, &cancel).await.unwrap();
    let Reader::Seekable(mut reader) = opened.reader else {
        panic!("expected seekable");
    };
    reader.seek(SeekFrom::Start(4)).await.unwrap();
    let err = reader.read(&mut [0u8; 4]).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    drop(reader);
    server.abort();

    // 2. Server truncates body before advertised Content-Range end.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = read_request_text(&mut socket).await;
        // Advertises 10 bytes, only sends 3 and closes socket.
        let _ = socket
            .write_all(
                b"HTTP/1.1 206 Partial Content\r\nETag: \"t1\"\r\nContent-Range: bytes 0-9/10\r\nContent-Length: 10\r\nConnection: close\r\n\r\nabc",
            )
            .await;
    });
    let provider = HttpProvider::new(config(address)).unwrap();
    let src = Source::Http(format!("http://{address}/trunc").parse().unwrap());
    let opened = provider.open(&src, &cancel).await.unwrap();
    let Reader::Seekable(mut reader) = opened.reader else {
        panic!("expected seekable");
    };
    let mut out = Vec::new();
    assert!(reader.read_to_end(&mut out).await.is_err());
    server.await.unwrap();
}
