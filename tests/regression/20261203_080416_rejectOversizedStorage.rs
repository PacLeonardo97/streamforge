//! Original report: "Fix oversized cache entries, bound allocations."
//! Symptom: reference cache admission can retain an entry larger than its budget.
//! Expected: reject oversized owned payload admission without exceeding reservations.
//! Conditions: generated 64 KiB torrent, 1 KiB storage budget, discovery disabled.
//! Reproduction blocker: no prior StreamForge implementation existed at report time;
//! reference source is UNLICENSED and was not copied/executed. This test was added
//! after independent initial implementation and does not claim a reference red run
//! or resolution of the reference LRU implementation. Whole-payload admission is the
//! deterministic replacement policy asserted here.
use streamforge_rs::{
    CancellationToken,
    torrent::{Config, Engine},
};
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_payload_is_rejected_without_retained_allocation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("generated.bin");
    tokio::fs::write(&path, vec![17; 65536]).await.unwrap();
    let bytes = super::fixture::metadata(&path).await;
    let control = Engine::new(Config {
        memory_bytes: 128 * 1024,
        ..Config::default()
    })
    .unwrap();
    let accepted = control
        .open_bytes(bytes.clone(), vec![], &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(accepted.files()[0].length, 65536);
    accepted.shutdown().await;
    assert_eq!(control.reserved_bytes(), 0);
    let engine = Engine::new(Config {
        memory_bytes: 1024,
        ..Config::default()
    })
    .unwrap();
    assert!(
        engine
            .open_bytes(bytes, vec![], &CancellationToken::new())
            .await
            .is_err()
    );
    assert_eq!(engine.reserved_bytes(), 0);
}
