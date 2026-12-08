//! Report: CI security audit found serde_json 1.0.154 affected by
//! RUSTSEC-2026-0649 and RUSTSEC-2026-0650. Expected: install a patched release
//! and preserve ordinary untrusted object keys rather than recursively treating
//! a user-supplied private RawValue marker as internal parser instructions.
//! Uses a small bounded payload instead of deliberately crashing on stack overflow.
//! RawValue-map injection is not exercised: this crate does not enable that API.
#[test]
fn untrusted_raw_marker_remains_an_ordinary_object_key() {
    let input = r#"{"$serde_json::private::RawValue":"[[[1]]]"}"#;
    let parsed: serde_json::Value = serde_json::from_str(input).unwrap();
    assert_eq!(parsed["$serde_json::private::RawValue"], "[[[1]]]");
    let deeply_nested = format!("{}1{}", "[".repeat(129), "]".repeat(129));
    assert!(serde_json::from_str::<serde_json::Value>(&deeply_nested).is_err());
}

#[test]
fn resolved_json_release_excludes_the_reported_vulnerable_versions() {
    let lock = include_str!("../../Cargo.lock");
    let section = lock
        .split("[[package]]")
        .find(|package| package.lines().any(|line| line == "name = \"serde_json\""))
        .expect("serde_json must remain resolved for media metadata/signaling");
    let version = section
        .lines()
        .find_map(|line| line.strip_prefix("version = \""))
        .unwrap()
        .trim_end_matches('"');
    let numbers: Vec<u64> = version
        .split('.')
        .map(|part| part.parse().unwrap())
        .collect();
    assert!(
        numbers.as_slice() >= [1, 0, 157].as_slice(),
        "reported advisories require serde_json >=1.0.157"
    );
}
