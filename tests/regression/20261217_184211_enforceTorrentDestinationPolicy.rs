//! Report: torrent destinations must be authorized before traffic, including
//! metadata resolution, trackers, DHT and PEX. Filtering contacts after I/O is
//! insufficient. Controlled fixtures use no public swarm or real credentials.
//! Expected: default policy denies loopback/private/reserved/rebound destinations
//! before TCP/UDP I/O; explicit finite fixture exceptions are exact and preserve
//! BEP27, cancellation, credential redaction, and resource cleanup.

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use streamforge_rs::{
    CancellationToken, Reader,
    torrent::{
        Config, Engine,
        dht::{Config as DhtConfig, Contacts, NodePolicy},
        dht_store::{Limits, MemoryStore},
        policy::{Destination, NetworkPolicy, ResolveFuture, Resolver, Traffic},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
};

async fn build_metainfo_with_options(
    payload: &[u8],
    announce: Option<&str>,
    private: bool,
) -> (Vec<u8>, [u8; 20]) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.bin");
    tokio::fs::write(&path, payload).await.unwrap();
    let base = super::fixture::metadata(&path).await;

    // Locate the `4:info` key in the bencoded metainfo produced by `create_torrent`.
    let info_marker = b"4:info";
    let info_pos = base
        .windows(info_marker.len())
        .position(|w| w == info_marker)
        .expect("create_torrent output contains 4:info");
    let info_dict = &base[info_pos + info_marker.len()..base.len() - 1];

    let mut final_info = info_dict.to_vec();
    if private {
        // Insert `7:privatei1e` in sorted bencode key order (after `6:pieces...`, before closing `e`).
        assert_eq!(final_info.last(), Some(&b'e'));
        final_info.pop();
        final_info.extend_from_slice(b"7:privatei1e");
        final_info.push(b'e');
    }

    let mut out = Vec::new();
    out.push(b'd');
    if let Some(url) = announce {
        out.extend_from_slice(b"8:announce");
        out.extend_from_slice(format!("{}:{url}", url.len()).as_bytes());
    }
    out.extend_from_slice(b"4:info");
    out.extend_from_slice(&final_info);
    out.push(b'e');

    let info_hash = {
        let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&out)
            .expect("constructed metainfo must parse");
        assert_eq!(parsed.info.data.private, private);
        parsed.info_hash.0
    };
    (out, info_hash)
}

#[tokio::test]
async fn unauthorized_initial_metadata_peer_is_denied_before_tcp_io() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let engine = Arc::new(
        Engine::new(Config {
            timeout: Duration::from_secs(2),
            ..Config::default()
        })
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    let worker_engine = engine.clone();
    let worker_cancel = cancel.clone();
    let operation = tokio::spawn(async move {
        worker_engine
            .open_magnet(
                "magnet:?xt=urn:btih:0000000000000000000000000000000000000000",
                vec![address],
                &worker_cancel,
            )
            .await
    });
    let connected = tokio::time::timeout(Duration::from_millis(500), listener.accept())
        .await
        .is_ok();
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(4), operation)
        .await
        .unwrap()
        .unwrap();
    if let Ok(torrent) = result {
        torrent.shutdown().await;
    }
    assert_eq!(engine.resources().admitted_sessions, 0);
    assert_eq!(engine.reserved_bytes(), 0);
    assert!(
        !connected,
        "unauthorized loopback metadata destination received TCP traffic before policy rejection"
    );
}

#[tokio::test]
async fn unauthorized_ipv6_loopback_peer_is_denied_before_tcp_io() {
    let Ok(listener) = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await else {
        return;
    };
    let address = listener.local_addr().unwrap();
    let engine = Arc::new(
        Engine::new(Config {
            timeout: Duration::from_secs(2),
            ..Config::default()
        })
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    let worker_engine = engine.clone();
    let worker_cancel = cancel.clone();
    let operation = tokio::spawn(async move {
        worker_engine
            .open_magnet(
                "magnet:?xt=urn:btih:0000000000000000000000000000000000000000",
                vec![address],
                &worker_cancel,
            )
            .await
    });
    let connected = tokio::time::timeout(Duration::from_millis(400), listener.accept())
        .await
        .is_ok();
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(4), operation)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err());
    assert_eq!(engine.resources().admitted_sessions, 0);
    assert_eq!(engine.reserved_bytes(), 0);
    assert!(
        !connected,
        "unauthorized IPv6 loopback peer received TCP traffic before policy rejection"
    );
}

#[test]
fn special_addresses_are_denied_and_exceptions_are_exact() {
    let policy = NetworkPolicy::public_internet();
    let denied = [
        "0.0.0.0",
        "10.1.2.3",
        "100.64.0.1",
        "127.0.0.1",
        "169.254.169.254",
        "172.16.0.1",
        "192.168.0.1",
        "192.0.2.1",
        "198.18.0.1",
        "198.51.100.1",
        "203.0.113.1",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "::",
        "::1",
        "fc00::1",
        "fe80::1",
        "ff02::1",
        "::ffff:8.8.8.8",
        "::ffff:127.0.0.1",
        "64:ff9b::7f00:1",
        "2001:db8::1",
        "2002:7f00:1::1",
        "3fff::1",
    ];
    for ip in denied {
        let address = SocketAddr::new(ip.parse().unwrap(), 443);
        for traffic in [
            Traffic::PeerTcp,
            Traffic::PeerUtp,
            Traffic::TrackerHttp,
            Traffic::TrackerHttps,
            Traffic::TrackerUdp,
            Traffic::Dht,
        ] {
            assert!(
                policy.authorize(address, traffic).is_err(),
                "{ip} {traffic:?}"
            );
        }
    }
    for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
        assert!(
            policy
                .authorize(SocketAddr::new(ip.parse().unwrap(), 443), Traffic::PeerTcp)
                .is_ok()
        );
        assert!(
            policy
                .authorize(SocketAddr::new(ip.parse().unwrap(), 0), Traffic::PeerTcp)
                .is_err()
        );
    }
    let local: SocketAddr = "127.0.0.1:12345".parse().unwrap();
    let pinned = NetworkPolicy::pinned([Destination::new(local, Traffic::Dht)]).unwrap();
    assert!(pinned.authorize(local, Traffic::Dht).is_ok());
    assert!(pinned.authorize(local, Traffic::PeerTcp).is_err());
    assert!(
        pinned
            .authorize("127.0.0.1:12346".parse().unwrap(), Traffic::Dht)
            .is_err()
    );
    assert!(
        pinned
            .authorize("8.8.8.8:12345".parse().unwrap(), Traffic::Dht)
            .is_err()
    );
    assert!(
        NetworkPolicy::pinned([Destination::new(
            "[::ffff:127.0.0.1]:12345".parse().unwrap(),
            Traffic::Dht
        )])
        .is_err()
    );
}

struct DenyAllResolver;
impl Resolver for DenyAllResolver {
    fn resolve<'a>(&'a self, _host: &'a str, _port: u16, _maximum: usize) -> ResolveFuture<'a> {
        Box::pin(async { Err(std::io::Error::other("offline fixture denies DNS")) })
    }
}

struct Answers {
    calls: AtomicUsize,
    values: Vec<SocketAddr>,
}
impl Resolver for Answers {
    fn resolve<'a>(&'a self, _host: &'a str, _port: u16, _maximum: usize) -> ResolveFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(self.values.clone()) })
    }
}

#[tokio::test]
async fn dns_answers_are_validated_together_and_cancellation_prevents_resolution() {
    let resolver = Arc::new(Answers {
        calls: AtomicUsize::new(0),
        values: vec![
            "8.8.8.8:80".parse().unwrap(),
            "127.0.0.1:80".parse().unwrap(),
        ],
    });
    let policy = NetworkPolicy::public_internet().with_resolver(resolver.clone());
    let cancel = CancellationToken::new();
    assert!(
        policy
            .resolve("fixture.invalid", 80, Traffic::TrackerHttp, &cancel)
            .await
            .is_err()
    );
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    cancel.cancel();
    assert!(
        policy
            .resolve("fixture.invalid", 80, Traffic::TrackerHttp, &cancel)
            .await
            .is_err()
    );
    assert!(
        policy
            .resolve_endpoint("8.8.8.8:80", Traffic::Dht, &cancel)
            .await
            .is_err()
    );
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dns_empty_excessive_and_wrong_port_answers_fail_closed() {
    for values in [
        vec![],
        vec!["8.8.8.8:81".parse().unwrap()],
        vec!["8.8.8.8:80".parse().unwrap(); 33],
    ] {
        let policy = NetworkPolicy::public_internet().with_resolver(Arc::new(Answers {
            calls: AtomicUsize::new(0),
            values,
        }));
        assert!(
            policy
                .resolve(
                    "fixture.invalid",
                    80,
                    Traffic::TrackerHttp,
                    &CancellationToken::new()
                )
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn explicitly_pinned_metadata_peer_can_receive_traffic_and_cancel_releases_resources() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let policy = NetworkPolicy::pinned([Destination::new(address, Traffic::PeerTcp)]).unwrap();
    let engine = Arc::new(
        Engine::new(Config {
            timeout: Duration::from_secs(2),
            ..Config::default()
        })
        .unwrap()
        .with_destination_policy(Arc::new(policy))
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    let worker = {
        let engine = engine.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            engine
                .open_magnet(
                    "magnet:?xt=urn:btih:0000000000000000000000000000000000000000",
                    vec![address],
                    &cancel,
                )
                .await
        })
    };
    let connection = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    cancel.cancel();
    drop(connection);
    assert!(
        tokio::time::timeout(Duration::from_secs(4), worker)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(engine.resources().admitted_sessions, 0);
    assert_eq!(engine.reserved_bytes(), 0);
}

struct RebindingResolver {
    pinned: SocketAddr,
    victim: SocketAddr,
    tracker_calls: AtomicUsize,
    rebind_calls: AtomicUsize,
}

impl Resolver for RebindingResolver {
    fn resolve<'a>(&'a self, host: &'a str, port: u16, _maximum: usize) -> ResolveFuture<'a> {
        let result = match host {
            "tracker.invalid" if port == self.pinned.port() => {
                self.tracker_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![self.pinned])
            }
            "rebind.invalid" if port == self.victim.port() => {
                self.rebind_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![self.victim])
            }
            _ => Err(std::io::Error::other("unexpected fixture hostname")),
        };
        Box::pin(async move { result })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_tracker_redirect_and_dns_rebinding_deny_unauthorized_destination_before_tcp_io() {
    let pinned_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let pinned_addr = pinned_listener.local_addr().unwrap();
    let victim_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_listener.local_addr().unwrap();

    let tracker_hits = Arc::new(AtomicUsize::new(0));
    let tracker_hits_bg = tracker_hits.clone();
    let server_stop = CancellationToken::new();
    let server_stop_bg = server_stop.clone();

    let tracker_task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! { biased;
                () = server_stop_bg.cancelled() => break,
                res = pinned_listener.accept() => res,
            };
            let Ok((mut stream, _)) = accepted else { break };
            tracker_hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://rebind.invalid:{}/announce\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                victim_addr.port()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });

    let resolver = Arc::new(RebindingResolver {
        pinned: pinned_addr,
        victim: victim_addr,
        tracker_calls: AtomicUsize::new(0),
        rebind_calls: AtomicUsize::new(0),
    });
    let policy = Arc::new(
        NetworkPolicy::pinned([Destination::new(pinned_addr, Traffic::TrackerHttp)])
            .unwrap()
            .with_resolver(resolver.clone()),
    );
    let announce = format!("http://tracker.invalid:{}/announce", pinned_addr.port());
    let (metainfo, _) =
        build_metainfo_with_options(b"tracker redirect fixture", Some(&announce), false).await;

    let engine = Engine::new(Config {
        public_discovery: true,
        timeout: Duration::from_secs(5),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap();
    let cancel = CancellationToken::new();
    let torrent = engine.open_bytes(metainfo, vec![], &cancel).await.unwrap();

    // Wait until the pinned tracker served the redirect and the resolver evaluated `rebind.invalid`.
    tokio::time::timeout(Duration::from_secs(4), async {
        while tracker_hits.load(Ordering::SeqCst) == 0
            || resolver.rebind_calls.load(Ordering::SeqCst) == 0
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pinned HTTP tracker and redirect resolution should have been attempted");

    // Victim must receive zero TCP connections after the unauthorized redirect target was resolved.
    let victim_connected =
        tokio::time::timeout(Duration::from_millis(300), victim_listener.accept())
            .await
            .is_ok();

    torrent.shutdown().await;
    server_stop.cancel();
    let _ = tracker_task.await;

    assert!(tracker_hits.load(Ordering::SeqCst) >= 1);
    assert!(resolver.rebind_calls.load(Ordering::SeqCst) >= 1);
    assert!(
        !victim_connected,
        "unauthorized redirect/rebind target received TCP I/O"
    );
    assert_eq!(engine.resources().admitted_sessions, 0);
    assert_eq!(engine.reserved_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_tracker_returned_unauthorized_peer_is_denied_before_tcp_io() {
    let pinned_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let pinned_addr = pinned_listener.local_addr().unwrap();
    let victim_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_peer.local_addr().unwrap();

    let tracker_hits = Arc::new(AtomicUsize::new(0));
    let tracker_hits_bg = tracker_hits.clone();
    let server_stop = CancellationToken::new();
    let server_stop_bg = server_stop.clone();

    let tracker_task = tokio::spawn(async move {
        let mut body = b"d8:intervali60e5:peers6:".to_vec();
        body.extend_from_slice(&[127, 0, 0, 1]);
        body.extend_from_slice(&victim_addr.port().to_be_bytes());
        body.push(b'e');
        loop {
            let accepted = tokio::select! { biased;
                () = server_stop_bg.cancelled() => break,
                res = pinned_listener.accept() => res,
            };
            let Ok((mut stream, _)) = accepted else { break };
            tracker_hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(header.as_bytes()).await;
            let _ = stream.write_all(&body).await;
        }
    });

    let policy = Arc::new(
        NetworkPolicy::pinned([Destination::new(pinned_addr, Traffic::TrackerHttp)])
            .unwrap()
            .with_resolver(Arc::new(DenyAllResolver)),
    );
    let announce = format!("http://{pinned_addr}/announce");
    let (metainfo, _) =
        build_metainfo_with_options(b"tracker peer fixture", Some(&announce), false).await;

    let engine = Engine::new(Config {
        public_discovery: true,
        timeout: Duration::from_secs(5),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap();
    let cancel = CancellationToken::new();
    let torrent = engine.open_bytes(metainfo, vec![], &cancel).await.unwrap();

    tokio::time::timeout(Duration::from_secs(4), async {
        while tracker_hits.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pinned HTTP tracker should have received announce");

    let victim_connected = tokio::time::timeout(Duration::from_millis(400), victim_peer.accept())
        .await
        .is_ok();

    torrent.shutdown().await;
    server_stop.cancel();
    let _ = tracker_task.await;

    assert!(
        !victim_connected,
        "unauthorized peer returned by HTTP tracker received TCP traffic"
    );
    assert_eq!(engine.resources().admitted_sessions, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_tracker_with_credentials_is_rejected_before_tcp_io() {
    let victim_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_listener.local_addr().unwrap();

    // Even if the destination socket is pinned, URL userinfo credentials must be rejected before I/O.
    let policy = Arc::new(
        NetworkPolicy::pinned([Destination::new(victim_addr, Traffic::TrackerHttp)])
            .unwrap()
            .with_resolver(Arc::new(DenyAllResolver)),
    );
    let announce = format!("http://alice:supersecret_token_xyz@{victim_addr}/announce");
    let (metainfo, _) = build_metainfo_with_options(b"cred fixture", Some(&announce), false).await;

    let engine = Engine::new(Config {
        public_discovery: true,
        timeout: Duration::from_secs(4),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap();
    let cancel = CancellationToken::new();
    let torrent = engine.open_bytes(metainfo, vec![], &cancel).await.unwrap();

    let victim_connected =
        tokio::time::timeout(Duration::from_millis(400), victim_listener.accept())
            .await
            .is_ok();
    torrent.shutdown().await;

    assert!(
        !victim_connected,
        "tracker URL with embedded credentials must never reach TCP I/O"
    );
    assert_eq!(engine.resources().admitted_sessions, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn udp_tracker_denies_unauthorized_and_allows_pinned_before_datagram_io() {
    let victim_udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_udp.local_addr().unwrap();
    let pinned_udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let pinned_addr = pinned_udp.local_addr().unwrap();

    // 1) Unauthorized UDP tracker receives zero datagrams.
    let announce_denied = format!("udp://{victim_addr}/announce");
    let (metainfo_denied, _) =
        build_metainfo_with_options(b"udp denied fixture", Some(&announce_denied), false).await;
    let engine_denied = Engine::new(Config {
        public_discovery: true,
        timeout: Duration::from_secs(4),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(Arc::new(
        NetworkPolicy::public_internet().with_resolver(Arc::new(DenyAllResolver)),
    ))
    .unwrap();
    let cancel = CancellationToken::new();
    let torrent = engine_denied
        .open_bytes(metainfo_denied, vec![], &cancel)
        .await
        .unwrap();
    let mut buf = [0u8; 512];
    let received_unauthorized =
        tokio::time::timeout(Duration::from_millis(400), victim_udp.recv_from(&mut buf))
            .await
            .is_ok();
    torrent.shutdown().await;
    assert!(
        !received_unauthorized,
        "unauthorized loopback UDP tracker received datagram before policy rejection"
    );

    // 2) Explicitly pinned UDP tracker DOES receive BEP 15 connect datagram (control check).
    let announce_allowed = format!("udp://{pinned_addr}/announce");
    let (metainfo_allowed, _) =
        build_metainfo_with_options(b"udp allowed fixture", Some(&announce_allowed), false).await;
    let policy = Arc::new(
        NetworkPolicy::pinned([Destination::new(pinned_addr, Traffic::TrackerUdp)])
            .unwrap()
            .with_resolver(Arc::new(DenyAllResolver)),
    );
    let engine_allowed = Engine::new(Config {
        public_discovery: true,
        timeout: Duration::from_secs(4),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap();
    let torrent = engine_allowed
        .open_bytes(metainfo_allowed, vec![], &cancel)
        .await
        .unwrap();
    let received_authorized =
        tokio::time::timeout(Duration::from_secs(3), pinned_udp.recv_from(&mut buf))
            .await
            .is_ok();
    torrent.shutdown().await;
    assert!(
        received_authorized,
        "explicitly pinned UDP tracker must receive connect datagram"
    );
    assert_eq!(engine_allowed.resources().admitted_sessions, 0);
}

fn bencode_transaction_id(bytes: &[u8]) -> Option<&[u8]> {
    // Minimal parser to extract `1:t<len>:<bytes>` from librqbit DHT query.
    let marker = b"1:t";
    let start = bytes.windows(marker.len()).position(|w| w == marker)? + marker.len();
    let colon = bytes[start..].iter().position(|b| *b == b':')?;
    let len: usize = std::str::from_utf8(&bytes[start..start + colon])
        .ok()?
        .parse()
        .ok()?;
    let val_start = start + colon + 1;
    bytes.get(val_start..val_start + len)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dht_learned_unauthorized_node_is_denied_before_udp_io() {
    let bootstrap_udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let bootstrap_addr = bootstrap_udp.local_addr().unwrap();
    let victim_udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_udp.local_addr().unwrap();

    let queries = Arc::new(AtomicUsize::new(0));
    let queries_bg = queries.clone();
    let stop = CancellationToken::new();
    let stop_bg = stop.clone();

    let dht_task = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let received = tokio::select! { biased;
                () = stop_bg.cancelled() => break,
                res = bootstrap_udp.recv_from(&mut buf) => res,
            };
            let Ok((len, peer)) = received else { break };
            let Some(tid) = bencode_transaction_id(&buf[..len]) else {
                continue;
            };
            queries_bg.fetch_add(1, Ordering::SeqCst);

            // Reply advertising an UNAUTHORIZED second loopback UDP node (`victim_addr`).
            let mut reply = b"d1:rd2:id20:".to_vec();
            reply.extend_from_slice(&[0x44; 20]);
            reply.extend_from_slice(b"5:nodes26:");
            reply.extend_from_slice(&[0x55; 20]);
            reply.extend_from_slice(&[127, 0, 0, 1]);
            reply.extend_from_slice(&victim_addr.port().to_be_bytes());
            reply.extend_from_slice(b"6:nodes60:5:token4:teste1:t");
            reply.extend_from_slice(format!("{}:", tid.len()).as_bytes());
            reply.extend_from_slice(tid);
            reply.extend_from_slice(b"1:y1:re");
            let _ = bootstrap_udp.send_to(&reply, peer).await;
        }
    });

    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let contacts = Arc::new(
        Contacts::new(
            store,
            DhtConfig {
                bootstrap_nodes: vec![bootstrap_addr],
                policy: NodePolicy::Pinned(vec![bootstrap_addr]),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let policy =
        Arc::new(NetworkPolicy::pinned([Destination::new(bootstrap_addr, Traffic::Dht)]).unwrap());
    let engine = Engine::new(Config {
        public_discovery: true,
        timeout: Duration::from_secs(5),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap()
    .with_dht_contacts(contacts)
    .unwrap();

    let (metainfo, _) = build_metainfo_with_options(b"dht learned node fixture", None, false).await;
    let cancel = CancellationToken::new();
    let torrent = engine.open_bytes(metainfo, vec![], &cancel).await.unwrap();

    tokio::time::timeout(Duration::from_secs(4), async {
        while queries.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pinned DHT bootstrap node should have received at least one query");

    let mut victim_buf = [0u8; 512];
    let victim_received = tokio::time::timeout(
        Duration::from_millis(450),
        victim_udp.recv_from(&mut victim_buf),
    )
    .await
    .is_ok();

    torrent.shutdown().await;
    stop.cancel();
    let _ = dht_task.await;

    assert!(
        !victim_received,
        "unauthorized DHT node learned from bootstrap reply received UDP traffic"
    );
    assert_eq!(engine.resources().admitted_sessions, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pex_advertised_unauthorized_peer_is_denied_before_tcp_io() {
    let pinned_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let pinned_addr = pinned_peer.local_addr().unwrap();
    let victim_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_peer.local_addr().unwrap();

    let (metainfo, info_hash) =
        build_metainfo_with_options(b"pex fixture payload", None, false).await;
    let pex_sent = Arc::new(AtomicUsize::new(0));
    let pex_sent_bg = pex_sent.clone();
    let peer_stop = CancellationToken::new();
    let peer_stop_bg = peer_stop.clone();

    let peer_task = tokio::spawn(async move {
        let accepted = tokio::select! { biased;
            () = peer_stop_bg.cancelled() => return,
            res = pinned_peer.accept() => res,
        };
        let Ok((mut stream, _)) = accepted else {
            return;
        };

        // Read BitTorrent 68-byte handshake from librqbit.
        let mut hs_in = [0u8; 68];
        if stream.read_exact(&mut hs_in).await.is_err() {
            return;
        }
        // Reply with valid BitTorrent handshake with BEP 10 extension bit (reserved[5] |= 0x10).
        let mut hs_out = Vec::with_capacity(68);
        hs_out.push(19u8);
        hs_out.extend_from_slice(b"BitTorrent protocol");
        let mut reserved = [0u8; 8];
        reserved[5] = 0x10;
        hs_out.extend_from_slice(&reserved);
        hs_out.extend_from_slice(&info_hash);
        hs_out.extend_from_slice(b"-SF0001-012345678901");
        if stream.write_all(&hs_out).await.is_err() {
            return;
        }

        // Send BEP 10 extended handshake advertising `ut_pex = 1`.
        let ext_hs = b"d1:md6:ut_pexi1eee";
        let mut msg = Vec::new();
        msg.extend_from_slice(&((2 + ext_hs.len()) as u32).to_be_bytes());
        msg.push(20u8); // Extended message ID
        msg.push(0u8); // Handshake sub-ID
        msg.extend_from_slice(ext_hs);
        if stream.write_all(&msg).await.is_err() {
            return;
        }

        // Wait briefly for client's extended handshake, then send BEP 11 `ut_pex` advertising `victim_addr`.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut pex_body = b"d5:added6:".to_vec();
        pex_body.extend_from_slice(&[127, 0, 0, 1]);
        pex_body.extend_from_slice(&victim_addr.port().to_be_bytes());
        pex_body.extend_from_slice(b"7:added.f1:\x00e");

        let mut pex_msg = Vec::new();
        pex_msg.extend_from_slice(&((2 + pex_body.len()) as u32).to_be_bytes());
        pex_msg.push(20u8); // Extended message ID
        pex_msg.push(1u8); // ut_pex sub-ID (librqbit registers ut_pex = 1)
        pex_msg.extend_from_slice(&pex_body);
        if stream.write_all(&pex_msg).await.is_ok() {
            pex_sent_bg.fetch_add(1, Ordering::SeqCst);
        }
        peer_stop_bg.cancelled().await;
    });

    let policy =
        Arc::new(NetworkPolicy::pinned([Destination::new(pinned_addr, Traffic::PeerTcp)]).unwrap());
    let engine = Engine::new(Config {
        timeout: Duration::from_secs(5),
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap();
    let cancel = CancellationToken::new();
    let torrent = engine
        .open_bytes(metainfo, vec![pinned_addr], &cancel)
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(4), async {
        while pex_sent.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pinned peer should have completed handshake and sent ut_pex");

    let victim_connected = tokio::time::timeout(Duration::from_millis(450), victim_peer.accept())
        .await
        .is_ok();

    torrent.shutdown().await;
    peer_stop.cancel();
    let _ = peer_task.await;

    assert!(
        !victim_connected,
        "unauthorized peer advertised via PEX received TCP traffic"
    );
    assert_eq!(engine.resources().admitted_sessions, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_torrent_preserves_bep27_and_cleanup_under_destination_policy() {
    let victim_tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let victim_addr = victim_tracker.local_addr().unwrap();
    let announce = format!("http://{victim_addr}/announce");
    let payload = vec![0xAB; 32_768];
    let (private_meta, _) = build_metainfo_with_options(&payload, Some(&announce), true).await;

    // 1) Public discovery with private metainfo is rejected before session admission or tracker I/O.
    let public_engine = Engine::new(Config {
        public_discovery: true,
        ..Config::default()
    })
    .unwrap();
    assert!(
        public_engine
            .open_bytes(private_meta.clone(), vec![], &CancellationToken::new())
            .await
            .is_err()
    );
    assert_eq!(public_engine.resources().admitted_sessions, 0);
    assert_eq!(public_engine.reserved_bytes(), 0);

    // 2) Private torrent with public_discovery=false and pinned local seeder transfers verified
    //    bytes cleanly without ever contacting the unauthorized tracker.
    let dir = tempfile::tempdir().unwrap();
    tokio::fs::write(dir.path().join("fixture.bin"), &payload)
        .await
        .unwrap();
    let (seed, seed_addr) = super::fixture::seed(dir.path(), private_meta.clone()).await;

    let policy =
        Arc::new(NetworkPolicy::pinned([Destination::new(seed_addr, Traffic::PeerTcp)]).unwrap());
    let private_engine = Engine::new(Config::default())
        .unwrap()
        .with_destination_policy(policy)
        .unwrap();
    let cancel = CancellationToken::new();
    let torrent = private_engine
        .open_bytes(private_meta, vec![seed_addr], &cancel)
        .await
        .unwrap();
    let Reader::Seekable(mut reader) = torrent.open_reader(0).await.unwrap() else {
        panic!("expected seekable reader")
    };
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), reader.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, payload);
    drop(reader);

    let tracker_contacted =
        tokio::time::timeout(Duration::from_millis(250), victim_tracker.accept())
            .await
            .is_ok();
    torrent.shutdown().await;
    seed.stop().await;

    assert!(
        !tracker_contacted,
        "private torrent with disabled public discovery must not contact unauthorized tracker"
    );
    assert_eq!(private_engine.resources().admitted_sessions, 0);
    assert_eq!(private_engine.reserved_bytes(), 0);
}
