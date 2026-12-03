# Validation record — 2026-12-03

Only macOS ARM64 was exercised locally: Apple M2 Pro, 16 GiB installed RAM,
Darwin 25.3.0, Rust 1.100.1, FFmpeg/FFprobe 9.1. Real FFmpeg was used with libvpx,
libopus, libx264 and AAC. Hardware acceleration was not validated.

## Passing commands

Run from the workspace root unless another manifest is shown:

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features --locked --offline
cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings
cargo test --workspace --all-targets --all-features --locked --offline
cargo test --workspace --doc --all-features --locked --offline
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked --offline
python3 scripts/check-regressions.py
bash scripts/feature-matrix.sh
cargo tree -p streamforge --no-default-features --edges normal --locked --offline
cargo check --manifest-path fuzz/Cargo.toml --offline
cargo run --manifest-path fuzz/Cargo.toml --locked --offline --bin packet_and_range -- -runs=10000 -max_len=2048
/usr/bin/time -l cargo bench -p streamforge-rtp --bench rtp --locked --offline
```

The workspace suite passed **29 tests**, with zero failures and zero ignored tests
in that run. There is also one passing compile-only Rustdoc example. Test output is
retained in [test-results.txt](test-results.txt). Six example targets compile through
all-targets validation; their interactive CLI workflows were not manually exercised.

Coverage includes shared admission/release, events/backpressure/cancellation,
timeouts/shutdown, local seeking, allowlisted/pinned sequential HTTP, redirect
rejection, magnets/paths/ranges, real local torrent seek/download/GET/HEAD/200/206/416,
oversize storage rejection and release, verified playable intervals, FFmpeg probes,
thumbnails, PCM, VP8/Opus and H.264/AAC conversion, remuxing, missing binaries,
invalid media/playlists, stdout/stderr limits, live-child cancellation/reaping on
Unix, actual RTP emission, parser mutation smoke, continuity/wraparound, local
WebRTC negotiation/reception and a generated-media cross-module E2E.

Three permanent UTC-named regression files preserve the brief's reported symptoms.
The registration checker verifies discovery and executes them. No previous
StreamForge implementation existed at the time of the reports; reproduction of
those reference symptoms on an old implementation was not performed. Their headers
record that blocker. The tests do not claim to fix the original application.

The feature script checked default/no-default, each individual `http`, `torrent`,
`ffmpeg`, `rtp`, `webrtc` feature, and the all-feature target graph. It also ran the
facade tests under the individual configurations. It did not exhaust every subset
of five features. Results and the minimal normal dependency graph are retained in
docs/api. Implementation crates are absent from the facade's normal default graph;
backend-specific Tokio features are enabled where used.

The libFuzzer smoke run exited successfully after 10,000 executions, but reported
missing sanitizer hooks and missing coverage instrumentation. Those warnings are
retained in docs/performance/fuzz-smoke.txt. This is not a passing sanitizer or
coverage-guided fuzz campaign. The deterministic Cargo mutation smoke passed too.

The RTP release microbenchmark and measurement limitations are recorded in
[performance/method.md](performance/method.md). No production media RSS, CPU, disk,
startup/seek latency, drift or long-run stability thresholds are established.

## Failed or incomplete gates

Security tools were installed into `/private/tmp/streamforge-tools` with:

```sh
cargo install --locked --root /private/tmp/streamforge-tools cargo-audit cargo-deny
```

Installed versions were cargo-audit 0.23.0 and cargo-deny 0.22.2. Installation
reported yanked versions in those tools' own locked build dependencies; this was
not a workspace compiler/clippy warning or a successful audit of the tool binaries.

The actual security commands were:

```sh
/private/tmp/streamforge-tools/bin/cargo-audit audit --db /private/tmp/streamforge-advisory-db --json
/private/tmp/streamforge-tools/bin/cargo-audit audit --db /private/tmp/streamforge-advisory-db --no-fetch --json
/private/tmp/streamforge-tools/bin/cargo-deny --format json check
/private/tmp/streamforge-tools/bin/cargo-deny --all-features --locked --offline --format json check
```

Both gates fail. Current reports are [security/audit.json](security/audit.json) and
[security/deny.json](security/deny.json). Three advisories remain:

| Advisory | Locked dependency | Dependency path / remediation constraint |
| --- | --- | --- |
| RUSTSEC-2026-0293 | ringbuf 0.4.8 | librqbit-utp 0.7.0; patched versions are >=0.5.2 |
| RUSTSEC-2026-0387 | crypto-bigint 0.5.5 | WebRTC/DTLS elliptic-curve dependency; patched versions are >=0.7.6 |
| RUSTSEC-2026-0620 | curve25519-dalek 4.1.3 | WebRTC/DTLS x25519 dependency; patched versions are >=5.1.0 |

A patch-level lockfile update cannot satisfy those semver-incompatible parent
requirements. Upstream upgrades or reviewed dependency changes remain necessary;
no advisory was ignored. Platform-specific applicability is not used as a waiver.

License checks reject option-ext's MPL-2.0 and webpki-root-certs'
CDLA-Permissive-2.0. The owner policy decision is pending. Sources and dependency
ban checks have zero errors; duplicate-version warnings remain in the deny report.
The initial wildcard errors on local workspace path dependencies were corrected
by adding explicit versions. Project license approval remains separately pending.

```sh
cargo package --workspace --allow-dirty --locked --offline
```

Workspace package verification failed: FFmpeg's package could not resolve the
unpublished streamforge-core 0.1.0 from crates.io. Packaging also warned about
pending license/repository metadata. No complete package verification, external
nonstandard-target packaging proof, name-availability check, release or publication
is claimed. All packages remain `publish = false`.

## Failure history and unverified scope

Initial sandbox network/loopback/cache-lock/sysctl denials were rerun through the
required approval mechanism; they were not silently skipped. Initial WebRTC testing
found the upstream gathering promise signals completion by closing its channel.
All-feature testing then exposed ambiguous Rustls provider selection; construction
now requires an application-selected provider. A short H.264 fixture clip initially
contained no video frame; the codec/remux test now uses the complete generated
fixture, while the existing VP8 conversion test retains seek/excerpt coverage.

Linux x86_64/ARM64 and Windows x86_64 are unverified locally. Native CI definitions
are present but were not triggered because nothing was pushed. Runner labels were
checked against [GitHub's runner reference](https://docs.github.com/en/actions/reference/runners/github-hosted-runners);
CI asserts the Rust host target and does not present emulation as native validation.

No coverage percentage, private-swarm/DHT/PEX robustness, TURN service validation,
hardware acceleration, progressive torrent playback, playback control, sustained
resource stability or full production readiness is claimed. See
[implementation-status.md](implementation-status.md) for remaining work.

No commit, push, publication or original SoundBot repository modification occurred.
