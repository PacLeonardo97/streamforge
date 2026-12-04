//! Report: cargo audit fails for crypto-bigint 0.5.5 (RUSTSEC-2026-0387),
//! curve25519-dalek 4.1.3 (RUSTSEC-2026-0620), and ringbuf 0.4.8
//! (RUSTSEC-2026-0293) through WebRTC and librqbit.
//! Expected: compatible upgrades remove vulnerabilities without advisory ignores.
//! Reproduction: inspect the checked-in lockfile, independent of network/platform.
//! This regression covers the compatible crypto-bigint upgrade. Remaining upstream
//! blockers remain enforced by cargo audit/deny and documented in the security
//! investigation; this test does not assert that the whole graph is safe.

#[test]
fn crypto_bigint_resolves_to_a_patched_release() {
    let lock = include_str!("../../Cargo.lock");
    for package in lock.split("[[package]]").skip(1) {
        if !package
            .lines()
            .any(|line| line == "name = \"crypto-bigint\"")
        {
            continue;
        }
        let version = package
            .lines()
            .find_map(|line| {
                line.strip_prefix("version = \"")
                    .and_then(|v| v.strip_suffix('"'))
            })
            .unwrap();
        let parts: Vec<u64> = version
            .split('.')
            .map(|part| part.parse().unwrap())
            .collect();
        assert!(
            parts.as_slice() >= [0, 7, 6].as_slice(),
            "RUSTSEC-2026-0387: vulnerable crypto-bigint {version}"
        );
    }
}
