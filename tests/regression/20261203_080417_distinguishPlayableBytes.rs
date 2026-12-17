//! Original report: "track contiguous playable bytes separately from downloaded bytes."
//! Symptom: downloaded totals can falsely report playback readiness at another position.
//! Expected: verified contiguous bytes are relative to the current file position;
//! zero bytes remain playable at EOF even after the entire file has downloaded.
//! Conditions: generated 64 KiB file, loopback seed, complete verified read.
//! Reproduction blocker: there was no previous StreamForge implementation to run
//! red. The UNLICENSED reference was inspected but not copied/executed. This is an
//! independent deterministic contract test, not a claim of fixing that application.
use std::sync::Arc;
use streamforge_rs::{
    CancellationToken, Reader,
    torrent::{
        Config, Engine,
        policy::{Destination, NetworkPolicy, Traffic},
    },
};
use tokio::io::AsyncReadExt;
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn playable_interval_depends_on_reader_position() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("generated.bin");
    let payload = vec![17; 65536];
    tokio::fs::write(&path, &payload).await.unwrap();
    let bytes = super::fixture::metadata(&path).await;
    let (seed, address) = super::fixture::seed(dir.path(), bytes.clone()).await;
    let policy =
        Arc::new(NetworkPolicy::pinned([Destination::new(address, Traffic::PeerTcp)]).unwrap());
    let engine = Engine::new(Config::default())
        .unwrap()
        .with_destination_policy(policy)
        .unwrap();
    let torrent = engine
        .open_bytes(bytes, vec![address], &CancellationToken::new())
        .await
        .unwrap();
    let Reader::Seekable(mut reader) = torrent.open_reader(0).await.unwrap() else {
        panic!("seekable reader")
    };
    let mut received = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        reader.read_to_end(&mut received),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(received, payload);
    drop(reader);
    assert_eq!(torrent.downloaded_bytes(), 65536);
    assert_eq!(torrent.playable_bytes(0, 65536).unwrap(), 0);
    assert_eq!(torrent.playable_bytes(0, 1000).unwrap(), 64536);
    torrent.shutdown().await;
    seed.stop().await;
    assert_eq!(engine.reserved_bytes(), 0);
}
