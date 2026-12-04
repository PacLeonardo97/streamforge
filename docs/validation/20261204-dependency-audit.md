# Dependency upgrade validation — 2026-12-04 UTC

See [the security investigation](../security/20261204-dependency-audit.md) for paths,
compatibility review, upstream constraints and migration recommendations.

Host: macOS ARM64, Apple M2 Pro. Rust 1.100.1, FFmpeg/FFprobe 9.1.
All commands ran at repository root. Socket tests ran outside the restricted
sandbox; the initial sandboxed Cargo metadata/check attempt could not resolve
index.crates.io, so downloads were retried with explicit network approval.

| Command | Actual outcome |
| --- | --- |
| `cargo info webrtc`, `cargo info librqbit`, `cargo info librqbit-utp`, `cargo info dtls` | Inspected current pinned versions and latest release information |
| `cargo info webrtc@0.17.3`, `cargo info webrtc@0.21.2`, `cargo info dtls@0.17.3` | Downloaded/inspected upstream releases |
| `cargo tree --all-features --locked -i crypto-bigint` (also curve25519-dalek and ringbuf) | Verified full reverse trees before and after upgrade |
| crates.io API release queries for webrtc, dtls, librqbit, librqbit-utp, elliptic-curve, x25519-dalek | Confirmed published versions and yanked status |
| `cargo test --test regression --locked crypto_bigint_resolves_to_a_patched_release` before update | Failed as expected on 0.5.5; [retained red output](20261204-dependency-audit-red.txt) |
| `cargo update -p webrtc --precise 0.17.3` | Resolved compatible published backend and cryptographic stack |
| `cargo fmt --all -- --check` | Passed |
| `cargo check --all-targets --all-features --locked` | Passed |
| `cargo clippy --all-targets --all-features --locked -- -D warnings` | Passed |
| `cargo test --all-targets --all-features --locked` | 43 tests passed; existing integration tests, real media/local WebRTC, deterministic torrent pipeline, fuzz smoke, examples and RTP benchmark target retained |
| `cargo test --doc --all-features --locked` | 1 doctest passed |
| `RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --locked` | Passed |
| `python3 scripts/check-regressions.py` | Verified and executed 15 tests in 6 files; new regression green |
| `python3 -m unittest discover -s scripts/tests -v` | 6 tests passed |
| `bash scripts/feature-matrix.sh` | Passed default, no-default and individual/full feature tests; all 32 feature subsets compiled with backend isolation |
| `PATH="/private/tmp/streamforge-tools/bin:$PATH" cargo audit --json` | Exit 1: 2 remaining vulnerabilities and 3 maintenance warnings |
| `PATH="/private/tmp/streamforge-tools/bin:$PATH" cargo deny --all-features --format json check` | Exit 1: 2 advisory errors; 0 license/source/ban errors; 29 duplicate-version warnings and 1 license warning |
| `python3 scripts/check-package.py --allow-dirty` | Passed archive content checks, package verification and extracted all-target/all-feature compilation |
| `git diff --check` | Passed |

Audit summary (no exceptions added):

```json
{
  "vulnerabilities": [
    {
      "id": "RUSTSEC-2026-0620",
      "package": "curve25519-dalek",
      "version": "4.1.3"
    },
    {
      "id": "RUSTSEC-2026-0293",
      "package": "ringbuf",
      "version": "0.4.8"
    }
  ],
  "maintenance_warnings": [
    "chrono",
    "crypto-hash",
    "pin-utils"
  ]
}
```

WebRTC 0.17.3 and the upgraded graph require native Linux x86_64/ARM64 and Windows
CI validation; those platforms were not executed locally. macOS validation covers
software media and local peer negotiation/delivery, not hardware acceleration,
public STUN/TURN or production load. No new performance or coverage percentage is
claimed. The changed lockfile was licensed with the existing deny policy; no
third-party code was copied or relicensed. No API source, existing test assertion,
workflow or advisory policy changed. No cargo publish, commit, push or release
creation was performed. Release remains blocked by the two advisory errors.
