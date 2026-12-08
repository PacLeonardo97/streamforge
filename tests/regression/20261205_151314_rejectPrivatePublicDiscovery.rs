//! Symptom: public discovery was constructed before supplied private metainfo
//! was inspected. Expected: reject private/public-policy mismatch before network
//! startup or storage admission. Conditions: bounded handcrafted legal metainfo.
//! Old live red run was not performed because it would permit public DHT traffic;
//! source inspection established the ordering flaw. No resolution claim is made
//! for magnets whose privacy is unknown before metadata discovery (ADR 0006).
use streamforge_rs::{
    CancellationToken, Error,
    torrent::{Config, Engine},
};

#[tokio::test]
async fn private_metainfo_rejects_public_discovery_before_session_admission() {
    let mut metadata = b"d4:infod6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:".to_vec();
    metadata.extend_from_slice(&[0x42; 20]);
    metadata.extend_from_slice(b"7:privatei1eee");
    assert!(
        librqbit_core::torrent_metainfo::torrent_from_bytes(&metadata)
            .unwrap()
            .info
            .data
            .private
    );
    let engine = Engine::new(Config {
        public_discovery: true,
        ..Default::default()
    })
    .unwrap();
    assert!(matches!(
        engine
            .open_bytes(metadata.clone(), vec![], &CancellationToken::new())
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(engine.reserved_bytes(), 0);
    let private = Engine::new(Config::default()).unwrap();
    let torrent = private
        .open_bytes(metadata, vec![], &CancellationToken::new())
        .await
        .unwrap();
    torrent.shutdown().await;
    assert_eq!(private.reserved_bytes(), 0);
}
