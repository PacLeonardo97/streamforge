# Local validation: DHT contacts, feedback and resource observations

Environment: macOS ARM64, Rust 1.100.1, external local FFmpeg/FFprobe.
This record concerns unreleased local changes after commit f87b97f.

## Implemented contracts

- Bounded, versioned memory/file DHT contact stores and explicit checkpointing via
  the existing engine. Private supplied metainfo is rejected before starting public
  discovery. This is contact restoration, not full routing-state persistence or
  resolution of ADR 0006's transport destination policy.
- Real receiver RTCP attribution and bounded subscription, opt-in adaptation with
  viewer limits, expiry, hysteresis and cooldowns, and actual controlled encoder
  replacement for keyframes/bitrate targets. The local peer receives newly encoded
  keyframes with persistent stream identity. No measured bandwidth, RTT or remote
  rendering claim is made.
- Scoped FFmpeg, torrent, RTP and WebRTC observations, with explicit distinctions
  between permits, owned handles, confirmed reaping, transfers, reads, queue
  admissions and receiver feedback. No process RSS or total descriptor claim.

## Commands and evidence

`bash scripts/quality.sh` passed in `/private/tmp/sf-stage85-quality.log`:
151 unit, 47 regression, 63 integration/E2E and one documentation test, **262
unique Rust tests**. The registration checker executes the same 47 regressions
again; these are not additional tests. Twenty-five Python policy tests passed.
The script includes format, all-target/all-feature check, Clippy with denied
warnings, all-target tests, doctests and rustdoc with denied warnings. Examples
compile and the deterministic parser mutation smoke target executes.

`bash scripts/feature-matrix.sh` passed in
`/private/tmp/sf-stage85-features.log`, including default/no-default, each feature,
full and all 32 feature subsets with backend dependency isolation.

`cargo test --locked --all-features --test rtp_resources --test playback_e2e`
passed four real socket observation tests and three playback peer tests. The
receiver test additionally checks FFmpeg/publisher resources after shutdown.
Subsequent additions assert four owned RTP/RTCP handles during playback and zero
after joined stop; their final full-suite result is recorded below.

A repeat full gate failed once at the existing
`ffmpeg::rtp_output::tests::dropping_output_releases_all_ports` immediate rebind
assertion with macOS `AddrInUse`, matching an earlier observed intermittent test
failure. The assertion was retained. The isolated rerun passed. Concurrent
allocation or external port reuse is a possible explanation, not a confirmed root
cause. This record does not claim that intermittent failure is fixed.

`cargo bench --locked --no-default-features --features rtp --bench rtp` passed:
1,000,000 iterations over a 1,200-byte VP8 RTP packet, release profile, macOS
ARM64: parse 2.06 ns/packet and continuity rewrite 8.19 ns/packet. These are local
microbenchmark observations under concurrent development load, not end-to-end
latency, cold/warm CI timings or universal performance thresholds.

`cargo package --all-features --locked --allow-dirty` failed verification again
with seven compiler errors against registry librqbit: five missing storage
admission/eviction methods, `progressive_max_inflight_pieces` and
`stream_with_read_ahead`. Log: `/private/tmp/sf-stage85-package.log`.
An archive listing or local patched build is not standalone package success.
No real publication or GitHub Release was executed.

No dependency graph changes were made by this block. Cargo.lock is unchanged;
new Cargo entries only register examples and tests. Dedicated local audit/deny
was not retriggered under AGENTS.md. Previously recorded security findings remain
blockers; this is not a new clean security audit.

## Unverified acceptance criteria

Native Linux/Windows validation, hardware acceleration beyond tested software
fallback, real TeamSpeak delivery, TURN/public-network congestion, decoded A/V
continuity, 30-minute/one-hour/four-hour soaks, coverage-guided fuzzing, >=85% line
coverage, process-wide CPU/RSS/disk bounds and standalone distribution remain
unproven. Consumer migration must preserve its stronger torrent destination
policy; contact validation does not authorize removing that implementation.

## Final rerun

`bash scripts/quality.sh` passed again after the RTP handle assertions were added:
262 unique Rust tests and 25 Python policy tests, with all required functional
checks and regression registration. Log: `/private/tmp/sf-stage85-final-rerun.log`.
The preceding intermittent rebind failure remains documented above; this passing
rerun is not represented as a fix for it. `git diff --check` also passed.

## Soundbar local consumer validation

In `/Users/pacheco/Desktop/pentelho-soundbar/apps/server-rust`, the following
sequence passed against this checkout, resolved by the existing ignored local
Cargo override (confirmed with `cargo tree --locked -p streamforge-rs --depth 0`):

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
cargo build --release --locked
```

Result: 94 tests passed, seven existing opt-in live tests not executed. This
includes four actual public StreamForge consumer tests: metadata/JPEG/PCM/
transcoding/concurrency/errors, candidate lifecycle, two media viewers and local
trackerless progressive ranges/seek/cleanup. TeamSpeak protocol fixtures are not
real TeamSpeak server validation. Release build completed successfully.

From the Soundbar root, `python3 scripts/check-media-boundaries.py` and
`python3 -m unittest discover -s scripts/tests -v` passed (nine Python tests).
The checker explicitly retains migration debt; it does not certify completed
migration. This block modified no tracked Soundbar files, production configuration,
GitHub workflows or dependency locks. Temporary Python bytecode created by the
validation commands was cleaned up. No production service was contacted.
