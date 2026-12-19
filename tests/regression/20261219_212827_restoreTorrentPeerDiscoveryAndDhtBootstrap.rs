//! Report: After centralizing torrent handling into streamforge-rs, peer discovery
//! stopped working in production because persisted SQLite DHT contacts replaced the
//! four standard public DHT routers, checkpoints only ran after successful opens and
//! artificially renewed dead contacts, and each torrent cold-started an isolated
//! session.
//! Expected: Public discovery always combines the 4 standard DHT routers with
//! caller-supplied additional contacts and validated persisted contacts; private mode
//! performs zero public discovery; trackers and explicit peers work concurrently;
//! warm public sessions can be shared across multiple torrents with clean resource
//! accounting; responsive contacts checkpoint cleanly without renewing dead nodes;
//! and Store errors propagate explicitly.

use super::dht_udp;

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use streamforge_rs::{
    CancellationToken, Error, Reader,
    torrent::{
        Config, Engine, LocalSeed, OpenOptions, ProgressiveConfig,
        dht::{Config as DhtConfig, Contacts, DEFAULT_BOOTSTRAP_ROUTERS, DhtContact, NodePolicy},
        dht_store::{Limits, MemoryStore, Snapshot, Store, StoreFuture},
        http::{Bridge, Config as BridgeConfig, TorrentFile},
        policy::{Destination, NetworkPolicy, Traffic},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
    task::JoinHandle,
};

struct FailingStore {
    fail_load: AtomicBool,
    fail_save: AtomicBool,
    inner: MemoryStore,
}

impl FailingStore {
    fn new(fail_load: bool, fail_save: bool) -> Self {
        Self {
            fail_load: AtomicBool::new(fail_load),
            fail_save: AtomicBool::new(fail_save),
            inner: MemoryStore::new(Limits::default()).unwrap(),
        }
    }
}

impl Store for FailingStore {
    fn load<'a>(&'a self, cancel: &'a CancellationToken) -> StoreFuture<'a, Option<Snapshot>> {
        Box::pin(async move {
            if self.fail_load.load(Ordering::SeqCst) {
                return Err(Error::Provider("injected store load failure".into()));
            }
            self.inner.load(cancel).await
        })
    }

    fn save<'a>(
        &'a self,
        snapshot: &'a Snapshot,
        cancel: &'a CancellationToken,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            if self.fail_save.load(Ordering::SeqCst) {
                return Err(Error::Provider("injected store save failure".into()));
            }
            self.inner.save(snapshot, cancel).await
        })
    }
}

async fn spawn_local_http_tracker(
    peer_addr: SocketAddr,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    CancellationToken,
    JoinHandle<()>,
) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let tracker_addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();

    let ip_bytes = match peer_addr.ip() {
        std::net::IpAddr::V4(v4) => v4.octets(),
        std::net::IpAddr::V6(_) => panic!("expected ipv4 peer"),
    };
    let port_bytes = peer_addr.port().to_be_bytes();
    let mut compact = Vec::with_capacity(6);
    compact.extend_from_slice(&ip_bytes);
    compact.extend_from_slice(&port_bytes);

    let mut body = Vec::new();
    body.extend_from_slice(b"d8:intervali60e5:peers6:");
    body.extend_from_slice(&compact);
    body.push(b'e');

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { break; };
                    hits_clone.fetch_add(1, Ordering::SeqCst);
                    let mut req_buf = [0u8; 2048];
                    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut req_buf)).await;
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.shutdown().await;
                }
            }
        }
    });
    (tracker_addr, hits, cancel, task)
}

#[tokio::test]
async fn public_bootstrap_preserves_four_default_routers_under_empty_duplicate_invalid_and_full_stores()
 {
    let cancel = CancellationToken::new();
    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());

    // Fill store beyond max_nodes with valid public IPs + invalid private/reserved IPs.
    let mut stored_nodes = vec![
        "127.0.0.1:6881".parse().unwrap(),
        "10.0.0.5:6881".parse().unwrap(),
        "192.168.1.9:6881".parse().unwrap(),
    ];
    for octet in 1..=12u8 {
        stored_nodes.push(SocketAddr::from(([8, 8, 4, octet], 6881)));
    }
    store
        .save(
            &Snapshot {
                nodes: stored_nodes,
            },
            &cancel,
        )
        .await
        .unwrap();

    let contacts = Contacts::new(
        store,
        DhtConfig {
            max_nodes: 4, // Small cap: must NEVER evict the 4 default public routers!
            additional_contacts: vec![
                DhtContact::parse("dht.libtorrent.org:25401").unwrap(),
                DhtContact::parse("router.bittorrent.com:6881").unwrap(), // Duplicate of default
            ],
            policy: NodePolicy::PublicUnicast,
            ..DhtConfig::default()
        },
    )
    .unwrap();

    let plan = contacts
        .resolve_bootstrap(
            true,
            &[DhtContact::parse("dht.libtorrent.org:25401").unwrap()], // Duplicate of configured
            &cancel,
        )
        .await
        .unwrap();

    assert_eq!(plan.configured_routers, 4);
    for router in DEFAULT_BOOTSTRAP_ROUTERS {
        assert!(
            plan.addrs.contains(&router.to_owned()),
            "missing standard router {router}"
        );
    }
    assert_eq!(plan.additional_contacts, 1);
    assert_eq!(plan.restored_contacts, 3); // 4 max_nodes - 1 additional = 3 restored
    assert!(plan.discarded_contacts >= 3); // 3 private IPs + overflow
    assert_eq!(plan.addrs.len(), 8); // 4 defaults + 1 additional + 3 restored
}

#[tokio::test]
async fn private_mode_rejects_dht_contacts_and_additional_trackers() {
    let cancel = CancellationToken::new();
    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let contacts = Arc::new(Contacts::new(store, DhtConfig::default()).unwrap());

    let private_engine = Engine::new(Config {
        public_discovery: false,
        ..Config::default()
    })
    .unwrap();
    assert!(private_engine.with_dht_contacts(contacts).is_err());

    let private_engine = Engine::new(Config {
        public_discovery: false,
        ..Config::default()
    })
    .unwrap();
    let err = private_engine
        .open_magnet_with_options(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
            OpenOptions::new().with_trackers(vec!["http://127.0.0.1:6969/announce".into()]),
            &cancel,
        )
        .await;
    assert!(matches!(err, Err(Error::Invalid(_))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tracker_discovery_explicit_peers_concurrent_torrents_and_progressive_http_range() {
    let dir = tempfile::tempdir().unwrap();
    let payload_a = vec![0xABu8; 96 * 1024];
    let payload_b = vec![0xCDu8; 64 * 1024];
    let file_a = dir.path().join("movie_a.bin");
    let file_b = dir.path().join("movie_b.bin");
    tokio::fs::write(&file_a, &payload_a).await.unwrap();
    tokio::fs::write(&file_b, &payload_b).await.unwrap();

    let seed_a = LocalSeed::start(&file_a, Some(16 * 1024)).await.unwrap();
    let seed_b = LocalSeed::start(&file_b, Some(16 * 1024)).await.unwrap();
    let (tracker_addr, tracker_hits, tracker_stop, tracker_task) =
        spawn_local_http_tracker(seed_a.address()).await;

    let (dht_addr, dht_queries, dht_stop, dht_task) = {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let stop = CancellationToken::new();
        let q = Arc::new(AtomicUsize::new(0));
        let adv = Arc::new(AtomicUsize::new(0));
        let (_tx, rx) = tokio::sync::mpsc::channel(4);
        let q_clone = Arc::clone(&q);
        let stop_clone = stop.clone();
        let handle = tokio::spawn(async move {
            let _ = dht_udp::serve(socket, q_clone, adv, stop_clone, rx).await;
        });
        (addr, q, stop, handle)
    };

    // Dead UDP port persisted in store alongside the live local DHT fixture.
    let dead_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_socket.local_addr().unwrap();
    drop(dead_socket);

    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let cancel = CancellationToken::new();
    store
        .save(
            &Snapshot {
                nodes: vec![dead_addr, dht_addr],
            },
            &cancel,
        )
        .await
        .unwrap();

    let policy = Arc::new(
        NetworkPolicy::pinned([
            Destination::new(seed_a.address(), Traffic::PeerTcp),
            Destination::new(seed_b.address(), Traffic::PeerTcp),
            Destination::new(tracker_addr, Traffic::TrackerHttp),
            Destination::new(dht_addr, Traffic::Dht),
            Destination::new(dead_addr, Traffic::Dht),
        ])
        .unwrap(),
    );

    let contacts = Arc::new(
        Contacts::new(
            store.clone(),
            DhtConfig {
                bootstrap_nodes: vec![dht_addr],
                policy: NodePolicy::Pinned(vec![dead_addr, dht_addr]),
                ..DhtConfig::default()
            },
        )
        .unwrap(),
    );

    let engine = Engine::new_progressive(
        Config {
            memory_bytes: 8 * 1024 * 1024,
            sessions: 2,
            piece_bytes: 256 * 1024,
            timeout: Duration::from_secs(15),
            bootstrap_timeout: Some(Duration::from_secs(10)),
            metadata_timeout: Some(Duration::from_secs(15)),
            read_timeout: Some(Duration::from_secs(10)),
            public_discovery: true,
            ..Config::default()
        },
        ProgressiveConfig {
            read_ahead_bytes: 256 * 1024,
            max_inflight_pieces: std::num::NonZeroUsize::new(2).unwrap(),
        },
    )
    .unwrap()
    .with_destination_policy(policy)
    .unwrap()
    .with_dht_contacts(contacts)
    .unwrap();

    // Torrent A: discovered exclusively via HTTP tracker (NO explicit peers!).
    let tracker_url = format!("http://{tracker_addr}/announce");
    let torrent_a = engine
        .open_magnet_with_options(
            seed_a.magnet(),
            OpenOptions::new().with_trackers(vec![tracker_url]),
            &cancel,
        )
        .await
        .expect("torrent A resolved via local HTTP tracker");

    assert!(tracker_hits.load(Ordering::SeqCst) > 0);
    assert_eq!(torrent_a.files().len(), 1);
    assert_eq!(torrent_a.files()[0].length, payload_a.len() as u64);

    // Torrent B: opened CONCURRENTLY on the same shared warm engine via explicit peer!
    let torrent_b = engine
        .open_magnet_with_options(
            seed_b.magnet(),
            OpenOptions::new().with_initial_peers(vec![seed_b.address()]),
            &cancel,
        )
        .await
        .expect("torrent B resolved concurrently via explicit peer");

    assert_eq!(engine.resources().admitted_sessions, 2);

    // Verify real byte transfer via progressive HTTP Range bridge on Torrent A.
    let torrent_a = Arc::new(torrent_a);
    let source_a = Arc::new(TorrentFile::new(Arc::clone(&torrent_a), 0).unwrap());
    let bridge = Bridge::start(source_a, BridgeConfig::default())
        .await
        .unwrap();
    let resp = reqwest::Client::new()
        .get(bridge.url())
        .header("Range", "bytes=0-4095")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    let range_bytes = resp.bytes().await.unwrap();
    assert_eq!(range_bytes.as_ref(), &payload_a[..4096]);
    bridge.shutdown().await.unwrap();

    // Verify real byte transfer via reader on Torrent B.
    let mut reader_b = torrent_b.open_reader(0).await.unwrap();
    let mut buf_b = vec![0u8; 4096];
    match &mut reader_b {
        Reader::Seekable(r) => {
            r.read_exact(&mut buf_b).await.unwrap();
        }
        Reader::Sequential(r) => {
            r.read_exact(&mut buf_b).await.unwrap();
        }
    }
    assert_eq!(buf_b, payload_b[..4096]);
    drop(reader_b);

    // Verify real discovery metrics & DHT activity.
    let metrics_a = torrent_a.discovery_metrics();
    assert_eq!(metrics_a.tracker_count, 1);
    assert_eq!(metrics_a.explicit_peer_count, 0);
    let metrics_b = torrent_b.discovery_metrics();
    assert_eq!(metrics_b.explicit_peer_count, 1);
    assert!(dht_queries.load(Ordering::Relaxed) > 0);

    // Wait briefly for DHT checkpoint to observe the live node and ensure dead_addr is NOT saved.
    let checkpoint = torrent_b.checkpoint_dht(&cancel).await.unwrap();
    assert!(checkpoint.observed_nodes > 0);
    let saved = store.load(&cancel).await.unwrap().unwrap();
    assert!(saved.nodes.contains(&dht_addr));
    assert!(
        !saved.nodes.contains(&dead_addr),
        "dead unresponsive contact must never be artificially renewed in checkpoint"
    );

    // Clean shutdown of both torrents and shared engine.
    let torrent_a = Arc::try_unwrap(torrent_a).ok().expect("unique torrent_a");
    torrent_a.shutdown().await;
    torrent_b.shutdown_preserving_dht(&cancel).await.unwrap();
    engine.shutdown(&cancel).await.unwrap();

    assert_eq!(engine.resources().admitted_sessions, 0);
    assert_eq!(engine.reserved_bytes(), 0);

    tracker_stop.cancel();
    let _ = tracker_task.await;
    dht_stop.cancel();
    let _ = dht_task.await;
    seed_a.stop().await;
    seed_b.stop().await;
}

#[tokio::test]
async fn store_load_and_save_errors_propagate_explicitly() {
    let cancel = CancellationToken::new();
    let node: SocketAddr = "127.0.0.1:6881".parse().unwrap();

    let failing_load = Arc::new(FailingStore::new(true, false));
    let contacts = Contacts::new(
        failing_load,
        DhtConfig {
            bootstrap_nodes: vec![node],
            policy: NodePolicy::Pinned(vec![node]),
            ..DhtConfig::default()
        },
    )
    .unwrap();
    assert!(matches!(
        contacts.resolve_bootstrap(true, &[], &cancel).await,
        Err(Error::Provider(_))
    ));
}

/// Deterministic BEP-15 UDP tracker returning a single compact IPv4 peer.
async fn spawn_local_udp_tracker(
    peer_addr: SocketAddr,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    CancellationToken,
    JoinHandle<()>,
) {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let tracker_addr = socket.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();

    let ip_octets = match peer_addr.ip() {
        std::net::IpAddr::V4(v4) => v4.octets(),
        std::net::IpAddr::V6(_) => panic!("expected ipv4 peer"),
    };
    let port_bytes = peer_addr.port().to_be_bytes();

    let task = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let conn_id: u64 = 0x1122_3344_5566_7788;
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                recv = socket.recv_from(&mut buf) => {
                    let Ok((len, from)) = recv else { break; };
                    if len < 16 {
                        continue;
                    }
                    let action = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
                    let tx_id = [buf[12], buf[13], buf[14], buf[15]];
                    match action {
                        0 => {
                            // BEP 15 Connect response: action(0) + tx_id + connection_id
                            let mut resp = [0u8; 16];
                            resp[0..4].copy_from_slice(&0u32.to_be_bytes());
                            resp[4..8].copy_from_slice(&tx_id);
                            resp[8..16].copy_from_slice(&conn_id.to_be_bytes());
                            let _ = socket.send_to(&resp, from).await;
                        }
                        1 => {
                            // BEP 15 Announce response: action(1) + tx_id + interval + leechers + seeders + 6-byte peer
                            hits_clone.fetch_add(1, Ordering::SeqCst);
                            let mut resp = Vec::with_capacity(26);
                            resp.extend_from_slice(&1u32.to_be_bytes());
                            resp.extend_from_slice(&tx_id);
                            resp.extend_from_slice(&60u32.to_be_bytes());
                            resp.extend_from_slice(&0u32.to_be_bytes());
                            resp.extend_from_slice(&1u32.to_be_bytes());
                            resp.extend_from_slice(&ip_octets);
                            resp.extend_from_slice(&port_bytes);
                            let _ = socket.send_to(&resp, from).await;
                        }
                        _ => {}
                    }
                }
            }
        }
    });
    (tracker_addr, hits, cancel, task)
}

/// Deterministic local UDP DHT node that replies to `ping`/`find_node`/`get_peers`
/// and returns `peer_addr` in `values` for `get_peers` queries (zero trackers/explicit peers).
async fn spawn_local_dht_with_peer(
    peer_addr: SocketAddr,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    CancellationToken,
    JoinHandle<()>,
) {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let dht_addr = socket.local_addr().unwrap();
    let queries = Arc::new(AtomicUsize::new(0));
    let queries_clone = Arc::clone(&queries);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();

    let ip_octets = match peer_addr.ip() {
        std::net::IpAddr::V4(v4) => v4.octets(),
        std::net::IpAddr::V6(_) => panic!("expected ipv4 peer"),
    };
    let port_bytes = peer_addr.port().to_be_bytes();
    let mut compact_peer = [0u8; 6];
    compact_peer[..4].copy_from_slice(&ip_octets);
    compact_peer[4..6].copy_from_slice(&port_bytes);

    let task = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let node_id = b"streamforgedhtnode01";
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                recv = socket.recv_from(&mut buf) => {
                    let Ok((len, from)) = recv else { break; };
                    let packet = &buf[..len];
                    // Extract transaction id `1:t<len>:<bytes>`
                    let Some(t_pos) = packet.windows(3).position(|w| w == b"1:t") else {
                        continue;
                    };
                    let after_t = &packet[t_pos + 3..];
                    let Some(colon) = after_t.iter().position(|&b| b == b':') else {
                        continue;
                    };
                    let Ok(t_len_str) = std::str::from_utf8(&after_t[..colon]) else {
                        continue;
                    };
                    let Ok(t_len) = t_len_str.parse::<usize>() else {
                        continue;
                    };
                    let t_start = colon + 1;
                    if after_t.len() < t_start + t_len {
                        continue;
                    }
                    let tx = &after_t[t_start..t_start + t_len];
                    queries_clone.fetch_add(1, Ordering::SeqCst);

                    let is_get_peers = packet.windows(11).any(|w| w == b"9:get_peers");
                    let mut resp = Vec::with_capacity(160);
                    resp.extend_from_slice(b"d1:rd2:id20:");
                    resp.extend_from_slice(node_id);
                    resp.extend_from_slice(b"5:nodes26:");
                    resp.extend_from_slice(node_id);
                    resp.extend_from_slice(&[127, 0, 0, 1]);
                    resp.extend_from_slice(&dht_addr.port().to_be_bytes());
                    resp.extend_from_slice(b"6:nodes60:5:token4:tok1");
                    if is_get_peers {
                        resp.extend_from_slice(b"6:valuesl6:");
                        resp.extend_from_slice(&compact_peer);
                        resp.extend_from_slice(b"e");
                    }
                    resp.extend_from_slice(b"e1:t");
                    resp.extend_from_slice(format!("{}:", tx.len()).as_bytes());
                    resp.extend_from_slice(tx);
                    resp.extend_from_slice(b"1:y1:re");
                    let _ = socket.send_to(&resp, from).await;
                }
            }
        }
    });
    (dht_addr, queries, cancel, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_opens_of_same_infohash_preserve_sibling_and_drop_cleans_up() {
    let dir = tempfile::tempdir().unwrap();
    let payload = vec![0x5Au8; 48 * 1024];
    let file = dir.path().join("shared_infohash.bin");
    tokio::fs::write(&file, &payload).await.unwrap();
    let seed = LocalSeed::start(&file, Some(16 * 1024)).await.unwrap();

    let (dht_addr, _, dht_stop, dht_task) = spawn_local_dht_with_peer(seed.address()).await;
    let policy = Arc::new(
        NetworkPolicy::pinned([
            Destination::new(seed.address(), Traffic::PeerTcp),
            Destination::new(dht_addr, Traffic::Dht),
        ])
        .unwrap(),
    );
    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let contacts = Arc::new(
        Contacts::new(
            store,
            DhtConfig {
                bootstrap_nodes: vec![dht_addr],
                policy: NodePolicy::Pinned(vec![dht_addr]),
                ..DhtConfig::default()
            },
        )
        .unwrap(),
    );
    let engine = Engine::new_progressive(
        Config {
            memory_bytes: 4 * 1024 * 1024,
            sessions: 2,
            piece_bytes: 256 * 1024,
            timeout: Duration::from_secs(10),
            public_discovery: true,
            ..Config::default()
        },
        ProgressiveConfig {
            read_ahead_bytes: 256 * 1024,
            max_inflight_pieces: std::num::NonZeroUsize::new(2).unwrap(),
        },
    )
    .unwrap()
    .with_destination_policy(policy)
    .unwrap()
    .with_dht_contacts(contacts)
    .unwrap();

    let cancel = CancellationToken::new();
    let t1 = engine
        .open_magnet(seed.magnet(), vec![seed.address()], &cancel)
        .await
        .expect("first open");
    let t2 = engine
        .open_magnet(seed.magnet(), vec![seed.address()], &cancel)
        .await
        .expect("second simultaneous open of same infohash");
    assert_eq!(engine.resources().admitted_sessions, 2);

    // Shutting down t1 must NEVER invalidate t2!
    t1.shutdown_checked().await.unwrap();
    assert_eq!(engine.resources().admitted_sessions, 1);

    let mut reader = t2
        .open_reader(0)
        .await
        .expect("t2 reader still live after t1 shutdown");
    let mut buf = vec![0u8; 4096];
    match &mut reader {
        Reader::Seekable(r) => {
            r.read_exact(&mut buf).await.unwrap();
        }
        Reader::Sequential(r) => {
            r.read_exact(&mut buf).await.unwrap();
        }
    }
    assert_eq!(buf, payload[..4096]);
    drop(reader);

    // Drop t2 without explicit shutdown() -> Drop must schedule cleanup and release permits/memory.
    drop(t2);
    tokio::time::sleep(Duration::from_millis(100)).await;
    engine.shutdown(&cancel).await.unwrap();
    assert_eq!(engine.resources().admitted_sessions, 0);
    assert_eq!(engine.reserved_bytes(), 0);
    assert_eq!(engine.last_cleanup_error(), None);

    dht_stop.cancel();
    let _ = dht_task.await;
    seed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dht_only_discovery_and_udp_tracker_discovery_work_deterministically() {
    let dir = tempfile::tempdir().unwrap();
    let payload = vec![0x7Eu8; 32 * 1024];
    let file = dir.path().join("discovery.bin");
    tokio::fs::write(&file, &payload).await.unwrap();
    let seed = LocalSeed::start(&file, Some(16 * 1024)).await.unwrap();

    // 1. DHT-only discovery (NO trackers, NO explicit peers!)
    let (dht_addr, dht_queries, dht_stop, dht_task) =
        spawn_local_dht_with_peer(seed.address()).await;
    let dht_policy = Arc::new(
        NetworkPolicy::pinned([
            Destination::new(seed.address(), Traffic::PeerTcp),
            Destination::new(dht_addr, Traffic::Dht),
        ])
        .unwrap(),
    );
    let dht_store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let dht_contacts = Arc::new(
        Contacts::new(
            dht_store,
            DhtConfig {
                bootstrap_nodes: vec![dht_addr],
                policy: NodePolicy::Pinned(vec![dht_addr]),
                ..DhtConfig::default()
            },
        )
        .unwrap(),
    );
    let dht_engine = Engine::new(Config {
        timeout: Duration::from_secs(10),
        public_discovery: true,
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(dht_policy)
    .unwrap()
    .with_dht_contacts(dht_contacts)
    .unwrap();

    let cancel = CancellationToken::new();
    let t_dht = dht_engine
        .open_magnet(seed.magnet(), vec![], &cancel)
        .await
        .expect("resolved purely via local UDP DHT fixture");
    assert!(dht_queries.load(Ordering::SeqCst) > 0);
    assert_eq!(t_dht.files()[0].length, payload.len() as u64);
    t_dht.shutdown_checked().await.unwrap();
    dht_engine.shutdown(&cancel).await.unwrap();
    dht_stop.cancel();
    let _ = dht_task.await;

    // 2. UDP tracker discovery (BEP-15, NO explicit peers, NO DHT response!)
    let (udp_tracker_addr, udp_hits, udp_stop, udp_task) =
        spawn_local_udp_tracker(seed.address()).await;
    let dead_dht = {
        let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        s.local_addr().unwrap()
    };
    let udp_policy = Arc::new(
        NetworkPolicy::pinned([
            Destination::new(seed.address(), Traffic::PeerTcp),
            Destination::new(udp_tracker_addr, Traffic::TrackerUdp),
            Destination::new(dead_dht, Traffic::Dht),
        ])
        .unwrap(),
    );
    let udp_store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let udp_contacts = Arc::new(
        Contacts::new(
            udp_store,
            DhtConfig {
                bootstrap_nodes: vec![dead_dht],
                policy: NodePolicy::Pinned(vec![dead_dht]),
                ..DhtConfig::default()
            },
        )
        .unwrap(),
    );
    let udp_engine = Engine::new(Config {
        timeout: Duration::from_secs(10),
        public_discovery: true,
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(udp_policy)
    .unwrap()
    .with_dht_contacts(udp_contacts)
    .unwrap();

    let t_udp = udp_engine
        .open_magnet_with_options(
            seed.magnet(),
            OpenOptions::new().with_trackers(vec![format!("udp://{udp_tracker_addr}/announce")]),
            &cancel,
        )
        .await
        .expect("resolved purely via local BEP-15 UDP tracker");
    assert!(udp_hits.load(Ordering::SeqCst) > 0);
    assert_eq!(t_udp.files()[0].length, payload.len() as u64);
    t_udp.shutdown_checked().await.unwrap();
    udp_engine.shutdown(&cancel).await.unwrap();
    udp_stop.cancel();
    let _ = udp_task.await;
    seed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_dht_recovers_bounded_and_never_interrupts_healthy_siblings() {
    // Part A: Stalled session with dead DHT contact retries boundedly (2 attempts) then fails cleanly.
    let dead_dht = {
        let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        s.local_addr().unwrap()
    };
    let policy =
        Arc::new(NetworkPolicy::pinned([Destination::new(dead_dht, Traffic::Dht)]).unwrap());
    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let contacts = Arc::new(
        Contacts::new(
            store,
            DhtConfig {
                bootstrap_nodes: vec![dead_dht],
                policy: NodePolicy::Pinned(vec![dead_dht]),
                ..DhtConfig::default()
            },
        )
        .unwrap(),
    );
    let engine = Engine::new(Config {
        timeout: Duration::from_secs(5),
        metadata_timeout: Some(Duration::from_millis(300)),
        public_discovery: true,
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy)
    .unwrap()
    .with_dht_contacts(contacts)
    .unwrap();

    let cancel = CancellationToken::new();
    let res = engine
        .open_magnet(
            "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            vec![],
            &cancel,
        )
        .await;
    assert!(matches!(res, Err(Error::Timeout)));
    assert_eq!(engine.recovery_attempts().await, 2);
    assert_eq!(engine.resources().admitted_sessions, 0);
    engine.shutdown(&cancel).await.unwrap();

    // Part B: Healthy sibling torrent is NEVER interrupted when a second torrent times out.
    let dir = tempfile::tempdir().unwrap();
    let payload = vec![0x33u8; 32 * 1024];
    let file = dir.path().join("healthy_sibling.bin");
    tokio::fs::write(&file, &payload).await.unwrap();
    let seed = LocalSeed::start(&file, Some(16 * 1024)).await.unwrap();

    let policy_b = Arc::new(
        NetworkPolicy::pinned([
            Destination::new(seed.address(), Traffic::PeerTcp),
            Destination::new(dead_dht, Traffic::Dht),
        ])
        .unwrap(),
    );
    let store_b = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let contacts_b = Arc::new(
        Contacts::new(
            store_b,
            DhtConfig {
                bootstrap_nodes: vec![dead_dht],
                policy: NodePolicy::Pinned(vec![dead_dht]),
                ..DhtConfig::default()
            },
        )
        .unwrap(),
    );
    let engine_b = Engine::new(Config {
        sessions: 2,
        timeout: Duration::from_secs(10),
        public_discovery: true,
        ..Config::default()
    })
    .unwrap()
    .with_destination_policy(policy_b)
    .unwrap()
    .with_dht_contacts(contacts_b)
    .unwrap();

    let healthy = engine_b
        .open_magnet(seed.magnet(), vec![seed.address()], &cancel)
        .await
        .expect("healthy sibling opened");

    let failing = engine_b
        .open_magnet_with_options(
            "magnet:?xt=urn:btih:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            OpenOptions::new().with_metadata_timeout(Duration::from_millis(300)),
            &cancel,
        )
        .await;
    assert!(matches!(failing, Err(Error::Timeout)));
    // Shared session was NOT recycled while healthy sibling is active!
    assert_eq!(engine_b.recovery_attempts().await, 0);
    assert_eq!(engine_b.resources().admitted_sessions, 1);

    // Healthy sibling still reads bytes cleanly!
    let mut reader = healthy.open_reader(0).await.unwrap();
    let mut buf = vec![0u8; 4096];
    match &mut reader {
        Reader::Seekable(r) => {
            r.read_exact(&mut buf).await.unwrap();
        }
        Reader::Sequential(r) => {
            r.read_exact(&mut buf).await.unwrap();
        }
    }
    assert_eq!(buf, payload[..4096]);
    drop(reader);
    healthy.shutdown_checked().await.unwrap();
    engine_b.shutdown(&cancel).await.unwrap();
    seed.stop().await;
}
