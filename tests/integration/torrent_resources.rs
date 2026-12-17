//! Generated local peers exercise public reader ownership and logical accounting.
//! No public discovery, external trackers, process-RSS estimates or disk quotas.
#[path = "../fixtures/local_seed.rs"]
mod local_seed;
use std::{io::SeekFrom, sync::Arc, time::Duration};
use streamforge_rs::{
    CancellationToken, Reader,
    torrent::{
        Config, Engine,
        http::{Bridge, Config as BridgeConfig, TorrentFile},
        policy::{Destination, NetworkPolicy, Traffic},
    },
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_readers_count_repeat_reads_bridge_and_cleanup() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let directory = tempfile::tempdir().unwrap();
        let payload: Vec<u8> = (0..65536).map(|n| (n % 251) as u8).collect();
        let path = directory.path().join("resource-fixture.bin");
        tokio::fs::write(&path, &payload).await.unwrap();
        let metadata = local_seed::metadata(&path).await;
        let (seed, address) = local_seed::seed(directory.path(), metadata.clone()).await;
        let policy =
            Arc::new(NetworkPolicy::pinned([Destination::new(address, Traffic::PeerTcp)]).unwrap());
        let engine = Engine::new(Config { sessions: 1, memory_bytes: 128 * 1024, ..Default::default() })
            .unwrap()
            .with_destination_policy(policy)
            .unwrap();
        let baseline = engine.resources();
        assert_eq!(baseline.session_limit, 1);
        assert_eq!(baseline.logical_payload_limit_bytes, 128 * 1024);
        assert_eq!(baseline.admitted_sessions, 0);
        assert_eq!(baseline.active_readers, 0);
        assert_eq!(baseline.delivered_bytes, 0);
        let cancel = CancellationToken::new();
        let torrent = Arc::new(engine.open_bytes(metadata, vec![address], &cancel).await.unwrap());
        assert_eq!(engine.resources().admitted_sessions, 1);
        assert!(torrent.open_reader(999).await.is_err());
        assert_eq!(engine.resources().active_readers, 0);
        let Reader::Seekable(mut first) = torrent.open_reader(0).await.unwrap() else { panic!("expected seekable reader") };
        let Reader::Seekable(mut second) = torrent.open_reader(0).await.unwrap() else { panic!("expected seekable reader") };
        assert_eq!(engine.resources().active_readers, 2);
        let mut bytes = [0; 128];
        first.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, payload[..128]);
        first.seek(SeekFrom::Start(0)).await.unwrap();
        first.read_exact(&mut bytes).await.unwrap();
        second.seek(SeekFrom::Start(500)).await.unwrap();
        second.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, payload[500..628]);
        assert_eq!(engine.resources().delivered_bytes, 384);
        drop(first);
        assert_eq!(engine.resources().active_readers, 1);
        let bridge = Bridge::start(Arc::new(TorrentFile::new(torrent.clone(), 0).unwrap()), BridgeConfig::default()).await.unwrap();
        let url = bridge.url().strip_prefix("http://").unwrap();
        let (address, route) = url.split_once('/').unwrap();
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("GET /{route} HTTP/1.1\r\nHost: localhost\r\nRange: bytes=1000-1099\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await.unwrap();
        assert!(response.starts_with(b"HTTP/1.1 206"));
        let offset = response.windows(4).position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
        assert_eq!(&response[offset..], &payload[1000..1100]);
        bridge.shutdown().await.unwrap();
        assert_eq!(engine.resources().active_readers, 1);
        // The bridge may read ahead beyond its requested response range. The
        // counter measures bytes handed to the bridge, not HTTP body bytes.
        assert!(engine.resources().delivered_bytes >= 484);
        let delivered = engine.resources().delivered_bytes;
        cancel.cancel();
        assert!(torrent.open_reader(0).await.is_err());
        assert_eq!(engine.resources().active_readers, 1);
        Arc::try_unwrap(torrent).ok().unwrap().shutdown().await;
        assert_eq!(engine.resources().admitted_sessions, 0);
        assert_eq!(engine.resources().active_readers, 1);
        assert_eq!(engine.resources().delivered_bytes, delivered);
        assert!(engine.resources().logical_payload_reserved_bytes > 0);
        drop(second);
        tokio::time::timeout(Duration::from_secs(5), async {
            while engine.resources().logical_payload_reserved_bytes != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        assert_eq!(engine.resources().active_readers, 0);
        assert_eq!(engine.resources().delivered_bytes, delivered);
        seed.stop().await;
        assert_eq!(tokio::fs::read(path).await.unwrap(), payload);
    }).await.unwrap();
}
