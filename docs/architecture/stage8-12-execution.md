# Media infrastructure completion, stages 8–12

## Verified starting state

2026-12-05: StreamForge is on feat/complete-media-infrastructure with a clean
working tree. Soundbar is on chore/update-rust-dependencies and has an existing
untracked apps/server-rust/.cargo directory, which must remain untouched.
PRs StreamForge #4 and Soundbar #3 are open and unmerged. No remote write,
publication, deployment or commit is authorized by this work.

The functional baseline was executed with scripts/quality.sh on macOS ARM64,
Rust 1.100.1. It passed 115 unit, 45 regression, 37 integration/E2E and one doc
test: 198 distinct Rust tests. The regression checker reruns are not extra tests.
Python release/CI checks also passed. An earlier sandboxed run failed socket
permission checks; unrestricted deterministic local-network execution passed.
Cargo.lock SHA-256: 97c9f8bac99e03ecf48a09c40b51e512fa7d9183f2b30981a5ad72939629c183.
Historical long-session packet counts are not evidence of a new soak run.

Shared memory was consulted through the local ai-memory service. The named
interrupted session contains mostly tool-call placeholders, so current source
and executable results take precedence over historical summaries.

## Ordered implementation contracts

1. Hardware: add bounded inventory, explicit OS/device observations, real encode
   and decode probes, parameter-specific validation and bounded refreshable cache.
   Integrate verified plans into real conversion with one controlled software
   fallback. Cancellation, input/security errors, resource limits, timeouts and
   publication errors must not trigger a fallback. No advertised backend becomes
   operational solely because it occurs in an FFmpeg listing.
2. Playback: reuse existing streaming/process and persistent RTP session ownership;
   serialize controls and distinguish requested, encoded and locally delivered
   positions. No claim of confirmed remote playback.
3. Ogg/Opus: extract incremental framing and timing without a new codec engine,
   with checked memory limits, EOF/cancellation/backpressure and real fixtures.
4. DHT: use existing librqbit persistence with bounded atomic snapshots and strict
   public/private separation; preserve consumer destination policy.
5. Feedback and observability: connect supported RTCP feedback to actual encoder
   actions with bounded hysteresis and expose finite-cardinality snapshots.
6. Distribution: retain indispensable progressive storage patches until a real
   independently resolved package works. A fork publication/upstream contribution
   is a separate external authorization, not permission to drop progressive I/O.
7. Soundbar migration: replace only proven generic mechanisms through public APIs,
   preserve application and TeamSpeak contracts, and update verified debt entries.
8. Validation: run local consumer tests, prepare separate timed soak suites and
   Pi 5/container instructions, then remove replaced legacy mechanisms. Real
   platform/hardware/TeamSpeak claims require actual execution.

## Completion evidence

Each block records changed APIs/files, resource/security boundaries, tests and
unavailable environments. Functional checks, feature isolation, registered
regressions, real media/local peers and package verification remain mandatory.
Dependency changes additionally require current audit/deny results. No CI
suppression or fake package success is permitted. Test-only simulated executables
supplement real FFmpeg runs; missing required FFmpeg/FFprobe fails media tests.

Hardware implementation belongs under ffmpeg; application databases and TeamSpeak
stay outside the library. Changes to the same files are serialized. Parallel
analysis was attempted, but subagents stopped on an account usage limit; their
unperformed work is not validation evidence.

## Local implementation through hardware, playback and Ogg/Opus

New modules: `ffmpeg::hardware`, `ffmpeg::ogg_opus`,
`ffmpeg::opus_stream`, and `webrtc::playback` (the latter requires ffmpeg/rtp as
well as webrtc). Existing APIs remain available. Pipeline sessions now expose
bounded live progress snapshots without claiming remote rendering or exact seek
positions. Resume/recovery requires an explicit absolute or replay-acknowledged
checkpoint choice. The playback worker cancels and joins each segment before
replacement and rejects invalid controls before cancellation.

The Ogg parser validates framing, CRC, headers, serial/sequence, continuation,
Opus packet framing/duration, pre-skip and EOS trimming. It is a demuxer, not an
Opus decoder. The encoder supervises local, owned-bridge and sequential provider
inputs; sequential seek is rejected. Raw Opus delivery does not implicitly carry
Ogg trimming to a remote decoder. Source-provider resolution stays consumer-owned.

Executed targeted tests include real software capability/conversion/cache tests,
native capability evidence, simulated timeout/false-success/fallback tests, a real
controller-to-WebRTC receiver test and seven Ogg/Opus tests. The real 123 ms fixtures
at 5/10/20/40/60 ms coded packet durations each produced 5,904 presentation samples,
matching independently decoded PCM. This is sample accounting, not A/V drift or
RSS measurement. On this macOS host the strict 64x48 H.264 VideoToolbox probes
rejected encode/decode; no validated hardware support is claimed. A successful
exit with CPU output was explicitly excluded from hardware decode proof.

The baseline-to-hardware block passed 206 distinct Rust tests and all 32 feature
subsets. The first later full playback/Ogg gate passed 218 distinct Rust tests;
the final sequential-input addition has a separate final gate log. Logs:
`/private/tmp/sf-stage81-final-quality.log`,
`/private/tmp/sf-stage81-features.log`,
`/private/tmp/sf-stage823-quality.log`,
`/private/tmp/sf-stage823-final-quality.log`,
`/private/tmp/sf-stage823-final-features.log`.
One earlier attempt failed the pre-existing RTP immediate-port-rebind test with
AddrInUse; subsequent full runs passed without weakening that assertion. Earlier
sandbox-only socket PermissionDenied failures are distinct from that observation.

Cargo.lock remains unchanged. Only test target registrations changed Cargo.toml;
no dependency source/version/features changed in this implementation. Dedicated
local audits were therefore not retriggered under AGENTS.md. Existing security
findings are not declared resolved by this functional validation.

Real `cargo package --all-features --locked --allow-dirty` failed archive
verification against registry librqbit, as documented in distribution-blockers.md.
No package success, clean-consumer success or release approval is claimed.

Soundbar has been inspected but not modified by this block. Its production
migration remains pending. The compatibility inventory records exact generic
seams; full registry replacement is unsafe until all currently used codecs and
protocols have equivalent library coverage. DHT persistence, connected RTCP
adaptation, comprehensive resource snapshots, multi-hour soak suites and verified
consumer replacement remain outstanding. No new platform, Pi 5 or real TeamSpeak
validation was executed. No commit, push, tag, release or publication occurred.

## Consolidated local validation and consumer execution

The final `bash scripts/quality.sh` execution passed 222 distinct Rust tests:
124 unit, 46 regression, 51 integration/E2E and one doctest. The final log is
`/private/tmp/sf-stage8-final-quality.log`. All 25 Python policy tests passed.
`python3 scripts/check-feature-isolation.py` passed all 32 feature subsets in
`/private/tmp/sf-stage8-final-isolation.log`. The full feature-matrix script also
passed before the final cancellation/regression-only refinements. No test or
warning rule was suppressed. Root Cargo.lock retains the starting SHA-256.

The new UTC-stamped regression
`20261205_145414_joinRangeBridgeCleanup.rs` is explicitly registered and executed.
It protects listener/stalled-request cleanup after the consumer's intermittent
failure, but does not claim deterministic reproduction or a production fix.
The original consumer assertion remains unchanged.

The existing consumer was then resolved against the local library and vendored
engine with an excluded standard `.cargo/config.toml` override. Only the two
local package source identities changed in the application lockfile. The normal
published dependency manifest remains unchanged. Four existing real consumer
integration tests passed. Consumer format/check/Clippy/release build passed; the
complete test rerun passed 94 tests with seven existing live/opt-in tests ignored.
The initial complete run failed the unchanged Range bridge cleanup assertion once.
A retry passing does not resolve that intermittent observation.

Source override changes triggered the mandatory consumer dependency audit using
cargo-audit 0.23.0 and cargo-deny 0.22.2 with refreshed RustSec data and the captured
actual local metadata/lock. Audit failed with nine advisories across four versions:
crypto-bigint0.5.5 via application p2560.13.2/elliptic-curve0.13.8;
direct curve25519-dalek4.1.3; libsqlite3-sys0.33.0 via rusqlite0.35.0; zip3.0.0
via utoipa-swagger-ui9.0.2 (six advisories). Chrono0.4.45 is unmaintained and
pin-project-lite0.2.18 is yanked. Deny also rejects the private application's
existing UNLICENSED metadata under the library's policy and reports duplicates.
No exceptions, incompatible patches, dependency upgrades or application relicensing
were introduced. This result supersedes any implication above that no security
validation was triggered anywhere: the library graph stayed unchanged; the later
consumer source overrides did trigger validation and it failed transparently.

The existing isolated Soundbar runner was started and /api/health returned ok.
Reported application initialization: 1,579 ms, excluding compilation. A single
idle macOS ARM64 sample at age49seconds measured RSS25,040KiB, psCPU0.0%, zero direct
children and one network descriptor. It was stopped through its owned session;
subsequent loopback health connection failed. This is not loaded CPU, peak RSS,
latency benchmarking, A/V continuity or a soak result. Production data/settings
were not used and no automatic TeamSpeak connection was initiated.

Consumer evidence and exact commands are in
`apps/server-rust/docs/STREAMFORGE_STAGE8_LOCAL.md` in Soundbar. Its four mandatory
phase documents were updated. Generic production duplication and migration debt
remain; testing existing public adapters is not full replacement of legacy paths.
The excluded override and the development lock resolution are not ready for a
published integration commit. No remote PR, CI workflow, deployment or production
service was modified.

## Modified file inventory for this local block

StreamForge:

- `CHANGELOG.md`
- `Cargo.toml`
- `README.md`
- `THIRD_PARTY_NOTICES.md`
- `docs/api/overview.md`
- `docs/architecture/consumer-compatibility.md`
- `docs/architecture/distribution-blockers.md`
- `docs/architecture/stage8-12-execution.md`
- `docs/decisions/0007-progressive-torrent-transport.md`
- `docs/decisions/0008-hardware-execution-evidence.md`
- `src/ffmpeg/hardware.rs`
- `src/ffmpeg/mod.rs`
- `src/ffmpeg/ogg_opus.rs`
- `src/ffmpeg/opus_stream.rs`
- `src/webrtc/mod.rs`
- `src/webrtc/pipeline.rs`
- `src/webrtc/playback.rs`
- `tests/e2e/playback.rs`
- `tests/integration/ffmpeg_media.rs`
- `tests/integration/ogg_opus.rs`
- `tests/regression/20261205_145414_joinRangeBridgeCleanup.rs`
- `tests/regression/mod.rs`

Soundbar:

- `apps/server-rust/Cargo.lock`
- `apps/server-rust/docs/BENCHMARKS.md`
- `apps/server-rust/docs/FEATURE_PARITY.md`
- `apps/server-rust/docs/MIGRATION_STATUS.md`
- `apps/server-rust/docs/STREAMFORGE_STAGE8_LOCAL.md`
- `apps/server-rust/docs/TEST_PARITY.md`

Local-only Soundbar configuration: `.cargo/config.toml` and its exclusion in
`.git/info/exclude`. Neither is a publication input. No application production
source file was modified; the tracked lock difference only selects local sources.
Staged changes appeared during validation; their index state was preserved. This
agent did not stage, commit, push, tag or publish changes.

## DHT contacts, receiver feedback and scoped resources

The next local block adds bounded optional DHT contact persistence through the
existing backend, attributed RTCP observation and explicit playback adaptation,
and scalar resource observations across FFmpeg, torrent, RTP and WebRTC. See
ADRs 0009/0010 and `docs/validation-stage8-feedback-resources.md` for actual
contracts and executed commands. The final functional rerun passed 262 distinct
Rust tests and 25 Python policy tests; all 32 feature subsets passed. One separate
repeat exposed the previously observed immediate UDP rebind test intermittency;
its assertion remains and no resolution is claimed.

No dependency graph changed. The archive was built but verification again failed
against official librqbit with seven missing progressive API contracts. No patch
was removed, fork published or public release created. Consumer torrent migration
remains constrained by ADR 0006 destination enforcement, not by absence of contact
persistence alone. Queue/handle snapshots are not RSS, disk or remote rendering.
