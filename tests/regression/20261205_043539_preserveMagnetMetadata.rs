//! Regression: consumers require complete magnet metadata.
//! Declared lengths are untrusted hints and must survive round trips.

use streamforge_rs::torrent::Magnet;

const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

#[test]
fn preserves_declared_length_and_display_name() {
    let raw = format!(" magnet:?xt=urn:btih:{HASH}&dn=Big+Buck+Bunny&xl=1048576 ");

    let magnet = Magnet::parse(&raw).unwrap();

    assert_eq!(magnet.hash, HASH);
    assert_eq!(magnet.name.as_deref(), Some("Big Buck Bunny"));
    assert_eq!(magnet.exact_length, Some(1_048_576));
    assert!(magnet.trackers.is_empty());

    let roundtrip = Magnet::parse(&magnet.canonical()).unwrap();

    assert_eq!(roundtrip.hash, magnet.hash);
    assert_eq!(roundtrip.name, magnet.name);
    assert_eq!(roundtrip.exact_length, magnet.exact_length);
}

#[test]
fn ignores_invalid_declared_lengths() {
    for length in ["0", "-1", "invalid", "18446744073709551616"] {
        let raw = format!("magnet:?xt=urn:btih:{HASH}&xl={length}");
        let magnet = Magnet::parse(&raw).unwrap();
        assert_eq!(magnet.exact_length, None);
    }
}

#[test]
fn preserves_tracker_urls_and_base32_hashes() {
    let raw = concat!(
        "magnet:?xt=urn:btih:",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "&tr=udp%3A%2F%2Ftracker.example%3A6969",
        "&xl=1024"
    );

    let magnet = Magnet::parse(raw).unwrap();

    assert_eq!(magnet.hash, "0".repeat(40));
    assert_eq!(magnet.exact_length, Some(1024));
    assert_eq!(
        magnet.trackers,
        vec!["udp://tracker.example:6969".to_owned()]
    );

    let roundtrip = Magnet::parse(&magnet.canonical()).unwrap();
    assert_eq!(roundtrip.trackers, magnet.trackers);
}

#[test]
fn ignores_empty_display_names() {
    let raw = format!("magnet:?xt=urn:btih:{HASH}&dn=+++");
    let magnet = Magnet::parse(&raw).unwrap();
    assert_eq!(magnet.name, None);
}
