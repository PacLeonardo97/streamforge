//! Real local DHT bootstrap/checkpoint/restart; no public bootstrap or tracker.
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use streamforge_rs::{
    CancellationToken, Error,
    torrent::{
        Config as TorrentConfig, Engine,
        dht::{Config, Contacts, NodePolicy},
        dht_store::{FileStore, Limits, MemoryStore, Snapshot, Store},
    },
};
use tokio::{net::UdpSocket, task::JoinHandle};

fn string<'a>(bytes: &'a [u8], at: &mut usize) -> Option<&'a [u8]> {
    let start = *at;
    while bytes.get(*at)?.is_ascii_digit() {
        *at += 1;
    }
    if *at == start || bytes.get(*at) != Some(&b':') {
        return None;
    }
    let length: usize = std::str::from_utf8(&bytes[start..*at]).ok()?.parse().ok()?;
    *at += 1;
    let end = at.checked_add(length)?;
    let value = bytes.get(*at..end)?;
    *at = end;
    Some(value)
}
fn skip(bytes: &[u8], at: &mut usize, depth: usize) -> Option<()> {
    if depth > 16 {
        return None;
    }
    match *bytes.get(*at)? {
        b'd' | b'l' => {
            *at += 1;
            while *bytes.get(*at)? != b'e' {
                skip(bytes, at, depth + 1)?;
            }
            *at += 1;
        }
        b'i' => {
            *at += 1;
            while *bytes.get(*at)? != b'e' {
                *at += 1;
            }
            *at += 1;
        }
        b'0'..=b'9' => {
            string(bytes, at)?;
        }
        _ => return None,
    }
    Some(())
}
fn transaction_id(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.first() != Some(&b'd') {
        return None;
    }
    let mut at = 1;
    while bytes.get(at) != Some(&b'e') {
        let key = string(bytes, &mut at)?;
        if key == b"t" {
            return string(bytes, &mut at);
        }
        skip(bytes, &mut at, 0)?;
    }
    None
}
async fn bootstrap_node() -> (
    SocketAddr,
    Arc<AtomicUsize>,
    CancellationToken,
    JoinHandle<()>,
) {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let queries = Arc::new(AtomicUsize::new(0));
    let count = queries.clone();
    let task = tokio::spawn(async move {
        let mut bytes = [0u8; 2048];
        loop {
            let (length, peer) = tokio::select! { biased; () = stop.cancelled() => break, packet = socket.recv_from(&mut bytes) => packet.unwrap() };
            assert!(peer.ip().is_loopback());
            let tid = transaction_id(&bytes[..length]).expect("valid librqbit DHT query");
            count.fetch_add(1, Ordering::Relaxed);
            let mut reply = b"d1:rd2:id20:".to_vec();
            reply.extend_from_slice(&[0x33; 20]);
            // Bootstrap contacts enter routing tables through returned compact
            // nodes. A response with no neighbors proves reachability only.
            reply.extend_from_slice(b"5:nodes26:");
            reply.extend_from_slice(&[0x33; 20]);
            reply.extend_from_slice(&[127, 0, 0, 1]);
            reply.extend_from_slice(&address.port().to_be_bytes());
            reply.extend_from_slice(b"6:nodes60:5:token4:teste1:t");
            reply.extend_from_slice(format!("{}:", tid.len()).as_bytes());
            reply.extend_from_slice(tid);
            reply.extend_from_slice(b"1:y1:re");
            socket.send_to(&reply, peer).await.unwrap();
        }
    });
    (address, queries, cancel, task)
}
fn contacts(store: Arc<dyn Store>, node: SocketAddr, initial: bool) -> Arc<Contacts> {
    Arc::new(
        Contacts::new(
            store,
            Config {
                bootstrap_nodes: if initial { vec![node] } else { Vec::new() },
                policy: NodePolicy::Pinned(vec![node]),
                ..Default::default()
            },
        )
        .unwrap(),
    )
}
async fn metadata() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legal.bin");
    tokio::fs::write(&path, b"legal local DHT fixture")
        .await
        .unwrap();
    librqbit::create_torrent(
        &path,
        Default::default(),
        &librqbit::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .as_bytes()
    .unwrap()
    .to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_dht_contacts_survive_file_restart_without_public_fallback() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (node, queries, stop, server) = bootstrap_node().await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bootstrap.state");
        let store = Arc::new(FileStore::new(&file, Limits::default()).unwrap());
        let engine = Engine::new(TorrentConfig {
            public_discovery: true,
            ..Default::default()
        })
        .unwrap()
        .with_dht_contacts(contacts(store.clone(), node, true))
        .unwrap();
        let token = CancellationToken::new();
        let bytes = metadata().await;
        let torrent = engine
            .open_bytes(bytes.clone(), vec![], &token)
            .await
            .unwrap();
        loop {
            let checkpoint = torrent.checkpoint_dht(&token).await.unwrap();
            if checkpoint.observed_nodes > 0 {
                assert_eq!(checkpoint.saved_nodes, 1);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(queries.load(Ordering::Relaxed) > 0);
        torrent.shutdown_preserving_dht(&token).await.unwrap();
        assert_eq!(store.load(&token).await.unwrap().unwrap().nodes, [node]);
        // A new file store and engine receive no configured bootstrap addresses.
        let store = Arc::new(FileStore::new(&file, Limits::default()).unwrap());
        let engine = Engine::new(TorrentConfig {
            public_discovery: true,
            ..Default::default()
        })
        .unwrap()
        .with_dht_contacts(contacts(store, node, false))
        .unwrap();
        let before = queries.load(Ordering::Relaxed);
        let torrent = engine.open_bytes(bytes, vec![], &token).await.unwrap();
        while queries.load(Ordering::Relaxed) == before {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        torrent.shutdown_preserving_dht(&token).await.unwrap();
        stop.cancel();
        server.await.unwrap();
    })
    .await
    .expect("local DHT restart deadline");
}
#[tokio::test]
async fn persistence_requires_public_consent_and_nonempty_bootstrap() {
    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let contacts = Arc::new(Contacts::new(store, Config::default()).unwrap());
    assert!(
        Engine::new(Default::default())
            .unwrap()
            .with_dht_contacts(contacts.clone())
            .is_err()
    );
    let engine = Engine::new(TorrentConfig {
        public_discovery: true,
        ..Default::default()
    })
    .unwrap()
    .with_dht_contacts(contacts)
    .unwrap();
    assert!(matches!(
        engine
            .open_bytes(metadata().await, vec![], &CancellationToken::new())
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(engine.reserved_bytes(), 0);
}
#[tokio::test]
async fn cancelled_shutdown_requests_stop_and_does_not_replace_checkpoint() {
    let (node, _, stop, server) = bootstrap_node().await;
    let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
    let token = CancellationToken::new();
    let original = Snapshot { nodes: vec![node] };
    store.save(&original, &token).await.unwrap();
    let engine = Engine::new(TorrentConfig {
        public_discovery: true,
        ..Default::default()
    })
    .unwrap()
    .with_dht_contacts(contacts(store.clone(), node, true))
    .unwrap();
    let torrent = engine
        .open_bytes(metadata().await, vec![], &token)
        .await
        .unwrap();
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        torrent.shutdown_preserving_dht(&cancelled).await,
        Err(Error::Cancelled)
    ));
    assert!(store.load(&token).await.unwrap().unwrap() == original);
    assert_eq!(engine.reserved_bytes(), 0);
    stop.cancel();
    server.await.unwrap();
}
