//! Report: dependency validation flags curve25519-dalek 4.1.3 / RUSTSEC-2026-0620,
//! ringbuf 0.4.8 / RUSTSEC-2026-0293, and unmaintained chrono, crypto-hash and pin-utils.
//! Expected: maintained compatible dependencies without weakening protocol or
//! feature contracts. Initial cargo-audit/deny output reproduces the findings.
//! No safe runtime exploit reproduction is claimed for those upstream packages.
//! This deterministic known-answer regression protects BEP 3 hashing while
//! reviewing alternative dependency backends; unresolved findings remain audit
//! blockers, not exceptions. No advisory database or extra audit runs in this test.

#[tokio::test]
async fn torrent_metadata_hash_preserves_the_bep3_known_answer() {
    use librqbit::{CreateTorrentOptions, create_torrent, spawn_utils::BlockingSpawner};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fixture.bin");
    tokio::fs::write(&path, b"StreamForge dependency backend compatibility\n")
        .await
        .unwrap();
    let metadata = create_torrent(
        &path,
        CreateTorrentOptions {
            name: Some("fixture.bin"),
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    // Independently calculated SHA-1 of the canonical BEP 3 info dictionary.
    assert_eq!(
        metadata.info_hash().as_string(),
        "025dd556c10eddbdcec2c543ab879f0a9dabf306"
    );
}
