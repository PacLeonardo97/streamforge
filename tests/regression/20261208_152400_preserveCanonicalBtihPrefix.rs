//! Symptom: migrating the consumer magnet adapter exposed percent-encoded URN
//! separators in Magnet::canonical, breaking its established literal BTIH prefix.
//! Expected: canonical BTIH remains literal and optional parameters remain safely
//! encoded. Local zero-hash fixture; no trackers or swarm connections are opened.
use streamforge_rs::torrent::Magnet;

#[test]
fn canonical_btih_prefix_preserves_consumer_contract_and_optional_parameters() {
    let hash = "0".repeat(40);
    let input = format!(
        "magnet:?xt=urn:btih:{hash}&dn=Local%20%2B%20fixture&xl=4096&tr=https%3A%2F%2Ftracker.invalid%2Fannounce%3Fx%3Da%26y%3Db"
    );
    let original = Magnet::parse(&input).unwrap();
    let canonical = original.canonical();
    assert!(canonical.starts_with(&format!("magnet:?xt=urn:btih:{hash}")));
    let roundtrip = Magnet::parse(&canonical).unwrap();
    assert_eq!(roundtrip.hash, original.hash);
    assert_eq!(roundtrip.name, original.name);
    assert_eq!(roundtrip.exact_length, original.exact_length);
    assert_eq!(roundtrip.trackers, original.trackers);
    assert!(librqbit_core::magnet::Magnet::parse(&canonical).is_ok());
}

#[test]
fn manually_constructed_hash_cannot_inject_canonical_query_parameters() {
    let magnet = Magnet {
        hash: "hash&dn=injected&tr=https://tracker.invalid".into(),
        name: Some("intended + name".into()),
        exact_length: None,
        trackers: Vec::new(),
    };
    let canonical = magnet.canonical();
    let url = url::Url::parse(&canonical).unwrap();
    let pairs: Vec<_> = url.query_pairs().collect();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].0, "xt");
    assert_eq!(pairs[0].1, format!("urn:btih:{}", magnet.hash));
    assert_eq!(pairs[1].0, "dn");
    assert_eq!(pairs[1].1, "intended + name");
    assert!(Magnet::parse(&canonical).is_err());
}
