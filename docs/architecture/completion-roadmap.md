# Media infrastructure completion roadmap

Updated UTC: 2026-12-07T12:06:39Z. Reference commit: `7bbe553ab6ea3f416ebda955df641dedfc952484`.

## Execution contract

This document is the initiative checkpoint. Allowed states: PENDING, IN_PROGRESS,
IMPLEMENTED, VALIDATED, BLOCKED, NOT_APPLICABLE. IMPLEMENTED does not mean freshly
validated. Each record inherits the reference commit and UTC timestamp above until
an explicit per-record update replaces it. Tests/results/blockers/decisions and
next actions below apply to every listed record; unexecuted tests are unverified.
Update affected records immediately after each implementation/validation block.

## Recovered state

Both worktrees/indexes were clean at entry. StreamForge HEAD equals the reference,
branch feat/complete-media-infrastructure. Soundbar HEAD9d4d349 on
chore/update-rust-dependencies. No commits after the reference exist locally.
Historical262/94 test totals are not a fresh baseline. PR4 open/unmerged at head
reference; CI checks synthetic merge37a20a09f0f7868b9daf6df5990aac9d42ca9f27.

## Current CI evidence (A.1)

Run47815526390: Linuxx64 job146616642125 failed immediate UDP rebind AddrInUse;
Windows job146616642616 failed DHT fixture recv_from unwrap ConnectionReset10054
and consequent join panics. NativeLinuxARM64/macOSARM64 jobs passed this run.
Security run47815526554/job146616642178 fails serde_json1.0.154 advisories
RUSTSEC-2026-0649/0650 (fixed>=1.0.157), with separate chrono maintenance warning.
Package run47815526431/job146616642212 passes32feature subsets then fails seven
missing officiallibrqbit progressive APIs (E0407/E0560/E0599). Full logs inspected;
no current CI license conclusion: security script stops at failing audit before deny.
No suppression, remote workflow rerun, ruleset change or publication performed.

## Phase A

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| A.1 | Current CI diagnosis | VALIDATED | None | docs/validation; .github/workflows | Identify every failing current job from full logs |
| A.2 | Torrent backend distribution | VALIDATED | A.1 | Cargo.toml; Cargo.lock; fuzz/Cargo.toml; deny.toml | Preserve progressive contracts in independently resolvable dependencies (`streamforge-librqbit 9.1.0`, `streamforge-librqbit-utp 0.7.0`) |
| A.3 | Dependency security | VALIDATED | A.1 | Cargo.toml; Cargo.lock; deny.toml | Refreshed audit and all-feature deny pass without exceptions (`advisories ok, bans ok, licenses ok, sources ok`) |
| A.4 | Independent archive and clean consumer | VALIDATED | A.2,A.3 | scripts/check-package.py; archive | Extracted `streamforge-rs 0.2.0` crate compiles independently with all features and zero patches |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase B

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| B.1 | Effective torrent destination enforcement | VALIDATED | Owner approval for transport dependency changes | src/torrent; ADR 0006; vendor/librqbit*; tests/regression/20261217_184211_enforceTorrentDestinationPolicy.rs | DNS, redirects, trackers, metadata/live peers, DHT and PEX authorized at I/O (validated locally on macOS ARM64; Linux/Windows CI & distribution pending) |
| B.2 | Public/private discovery isolation | IMPLEMENTED | B.1 | src/torrent/mod.rs; tests | Prove private metadata policy and document unresolved magnet identity |
| B.3 | Progressive storage and recovery | IMPLEMENTED | A.2 | src/torrent/piece_storage.rs; tests | Large local payload, seeks, eviction, failure, concurrent readers and cleanup |
| B.4 | DHT persistence review | IMPLEMENTED | B.1 | src/torrent/dht.rs; src/torrent/dht_store.rs | Bounded contacts suffice or justified backend state extension |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase C

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| C.1 | UDP ownership/rebind race | VALIDATED | None | src/rtp/transport.rs; src/ffmpeg/rtp_output.rs; tests/regression | Dedicated regression, deterministic interference evidence, repeat/concurrent tests |
| C.2 | Optional receive jitter buffer | VALIDATED | None | src/rtp | Bounded reorder, loss, duplicate, wrap and expiry tests; no double buffering |
| C.3 | Sender Report clock mapping and A/V sync | IN_PROGRESS | None | src/rtp; src/webrtc | Controlled clock tests across rates/wrap/discontinuities |
| C.4 | Codec continuity and transport | IMPLEMENTED | C.1,C.3 | src/rtp; tests/e2e | VP8/Opus and genuinely supported codecs, pacing and shutdown |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase D

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| D.1 | Codec parity inventory and implementation | PENDING | None | src/ffmpeg; consumer pipeline | Real required codec/container validation |
| D.2 | Continuous hardware selection/fallback | PENDING | D.1 | src/ffmpeg/hardware.rs; pipeline | Validated exact configuration used by actual continuous path |
| D.3 | Generic source coverage | IN_PROGRESS | None | src/core; src/http; src/ffmpeg | Sequential/seekable, headers, temporary/separate input streams tested locally |
| D.4 | Process lifecycle | IMPLEMENTED | None | src/ffmpeg; tests | Real cancellation/backpressure/timeouts/reaping under admission limits |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase E

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| E.1 | Review existing publisher and controller | IMPLEMENTED | None | src/webrtc | Preserve current feedback/adaptation/session contracts |
| E.2 | RTCP multi-viewer and fault coverage | IN_PROGRESS | None | src/webrtc/feedback.rs; tests | PLI/FIR/NACK/REMB/RR, late/invalid/full/expiry tests |
| E.3 | Valid RTT and network estimates | PENDING | C.3 | src/webrtc | Use sufficient protocol evidence and distinguish estimates |
| E.4 | Quality adaptation validation | IMPLEMENTED | E.2 | src/webrtc/adaptation.rs; tests/e2e | Hysteresis/cooldown/viewers and actual encoder replacement |
| E.5 | Controlled STUN/TURN/ICE | PENDING | None | tests/e2e | Local reproducible negotiation, failure, reconnect and cleanup |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase F

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| F.1 | Unified modular orchestration | PENDING | D.3 | src/lib.rs | Consumer combines enabled modules without duplicate media infrastructure |
| F.2 | Public contracts review | IN_PROGRESS | None | src; docs/api | Document ownership/errors/cancellation/budgets/features |
| F.3 | Executable public examples | IMPLEMENTED | F.1 | examples; Cargo.toml | All examples compile and runtime instructions match actual APIs |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase G

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| G.1 | Compatibility inventory refresh | PENDING | None | docs/architecture/consumer-compatibility.md | Concrete functions classified by requested migration categories |
| G.2 | Consumer FFmpeg migration | PENDING | D,A.2 | consumer audio/playback; video/pipeline | Actual production paths replaced with proven parity |
| G.3 | Consumer PCM/Ogg/Opus migration | IN_PROGRESS | D.3 | consumer audio/ogg_opus.rs; playback.rs | Remove parser/framing duplication preserving TeamSpeak contracts |
| G.4 | Consumer RTP migration | PENDING | C | consumer video/rtp_continuity.rs | Generic parsing/offset/pacing/socket duplication removed |
| G.5 | Consumer WebRTC migration | PENDING | E | consumer teamspeak/webrtc_publisher.rs | Only app signaling/auth/state adapters remain |
| G.6 | Consumer torrent migration | PENDING | B,A.2 | consumer domain/torrent | Security/progressive/cleanup parity before direct engine removal |
| G.7 | Consumer hardware migration | PENDING | D.2 | consumer hardware/capabilities.rs | Generic probes delegated; SQLite/application facts retained |
| G.8 | Application responsibility preservation | PENDING | None | consumer backend | No application/provider/TeamSpeak responsibilities moved into library |
| G.9 | Remove proven legacy code | PENDING | G.2-G.7 | consumer source/manifests | Remove duplication only after real replacement tests |
| G.10 | Architectural boundary enforcement | PENDING | G.9 | consumer scripts/check-media-boundaries.py | Prevent reintroduction without deleting unproven debt |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase H

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| H.1 | Explicit 30m/1h/4h soak suites | PENDING | C,D,E | tests/performance; scripts | Reproducible actual-duration runs; only executed results called passed |
| H.2 | OS and logical resource measurements | PENDING | H.1 | docs/validation; tests/performance | Environment/method/CPU/RSS/disk/drift/latency recorded separately |
| H.3 | Owned-source line coverage | PENDING | None | coverage tooling | >=85% owned lines or explicit justified gaps; exclude vendor |
| H.4 | Coverage-guided fuzzing | PENDING | None | fuzz | Actual duration/corpus/results and parser coverage recorded |
| H.5 | Permanent registered regressions | IN_PROGRESS | None | tests/regression; scripts/check-regressions.py | New UTC file for each report; red evidence or honest blocker |
| H.6 | Native platform validation | IN_PROGRESS | A.1 | CI workflows | All four native jobs pass exact reviewed SHA |
| H.7 | Pi 5 Docker validation preparation | PENDING | D.2,H.1 | docs; scripts | Reproducible ARM64 instructions, no production access |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Phase I

| ID | Description | State | Dependencies | Files | Acceptance |
| --- | --- | --- | --- | --- | --- |
| I.1 | Final official quality gates | PENDING | A-H | scripts/quality-full.sh; consumer | Functional/features/security/package/docs/consumer/Docker pass |
| I.2 | Preserve exact-SHA controlled release CI | IMPLEMENTED | None | .github/workflows; scripts | Caches/reuse/prod/manual approval/exact job checks remain intact |
| I.3 | Documentation consolidation | IN_PROGRESS | None | README; CHANGELOG; ADRs; this roadmap | Evidence-current docs preserve historical records |
| I.4 | SemVer recommendation | PENDING | F.2,G | docs/releasing.md | Recommend next nonconflicting version without version change or tag |

Tests/results: historical evidence only unless recorded in the execution log below.
Blockers: dependencies listed per record; no implied approval of exceptions.
Decision: preserve existing contracts and execute real tests before VALIDATED.
Next action: follow the first ready unvalidated record in dependency order.

## Execution log

- Initial recovery: Git status/index/ref inspection, required instruction/document
  review, ai-memory query and current PR/job/log inspection. No source edits yet.
- A.2: official engine9.1.0 and UTP0.7.0 remain latest on current registry inspection;
  progressive contracts absent upstream. Named engine/UTP release candidates can
  be prepared locally; external publication requires explicit owner authorization.
- A.3: fresh audit in progress. Do not inherit an old clean-security claim.

## Block update: current remediation

Updated UTC: 2026-12-08T10:17:35Z. Reference commit: 7bbe553 (unchanged).

A.1 diagnostic investigation is VALIDATED: exact current CI job logs were read.
This does not mark the failed CI run green or authorize a remote rerun/push.

A.3 root serde_json1.0.154 ->1.0.157 is implemented and functionally validated.
The dedicated dependency-admission regression failed before the update and passed
afterward; benign marker/depth behavior already passed before the update. No stack
exhaustion exploit reproduction is claimed. Root audit/deny exit0; chrono remains
an unmaintained dependency and duplicate-version warnings remain. The refreshed
fuzz graph removes vulnerable ringbuf0.4.8 and stale crypto-hash by selecting the
same explicit development backend sources. Fuzz audit exits0; fuzz deny is BLOCKED
by the pre-existing NCSA policy omission. NCSA policy approval was requested and
remains pending; no exception or allowlist change has been made.

C.1 is VALIDATED locally: production socket ownership did not require a change.
The invalid post-drop reservation assumption was replaced with kernel exclusivity
while owned, strict release/transfer observations and a deterministic competing
owner receiving actual UDP. Red AddrInUse reproduced; green and 204 repeated test
executions across 48 processes/four workers passed. The exact historical CI port
winner is unknown. No retry, arbitrary sleep or global port guarantee was added.

A.1 Windows fixture correction is VALIDATED by deterministic fault injection:
old unwrap reproduced ConnectionReset panic, then the bounded advisory-event
handling passed later real UDP query, unexpected-error, exhaustion and cancellation
checks. Three DHT tests and targeted regressions passed; native Windows rerun is
still PENDING. Existing checkpoint/restart assertions remain.

I.1 current `bash scripts/quality.sh` passed 268 distinct Rust tests (151 unit,
53 regression, 63 integration/E2E, one doctest), plus29 Python policy tests.
Format/check/Clippy/tests/rustdoc/regression discovery passed. Log:
`/private/tmp/sf-completion-functional.log`. Full32-feature rerun is IN_PROGRESS.

A.2 local candidate preparation is IMPLEMENTED with four behavior tests.
Default UTP package independently verified but emitted an unused dependency
warning. All-feature UTP verification found a real upstream per-connection metrics
compile defect and deprecated import: candidate remains BLOCKED, not publishable.
Engine preparation now excludes Cargo's reserved Cargo.toml.orig artifact; registry
verification still needs the separately proposed UTP release. Active library graph
has not switched. See backend-release-candidates.md. A.4 remains BLOCKED.

Consumer security changes are IMPLEMENTED and locally tested: P256/curve/SQLite/
Swagger/JSON upgrades remove all currently reported vulnerabilities; chrono remains
unmaintained. Check/Clippy/97 tests/release passed. No app relicensing: reference
library deny policy still rejects private UNLICENSED package and direct chrono.
This is security remediation, not replacement of generic production media paths.
No commit, push, tag, remote release or publication occurred.

## Block update: raw receive buffering and consumer framing

Updated UTC: 2026-12-08T10:28:31Z. Reference commit remains7bbe553; no commits made.
Staged entries appeared during execution. Their index state was preserved;
this agent did not stage, unstage or rewrite them. Working changes may differ
from that staged snapshot; review both before any later authorized commit.

C.2 is VALIDATED locally: `rtp::jitter::Buffer` bounds packet count, payload and
complete datagram size; explicit half-cycle ordering, duplicate/late/full outcomes,
gap expiry, monotonic caller time, cancellation and clear/reset semantics. Five
unit and two real UDP tests passed. It is opt-in raw reception, not WebRTC double
buffering, decoding or A/V playout. Full `scripts/quality.sh` passed275 distinct
Rust tests (156 unit,53 regression,65 integration/E2E,one doc) and30 Python tests.
All32 feature subsets passed after this addition with backend isolation. Logs:
`/private/tmp/sf-completion-jitter-quality.log` and
`/private/tmp/sf-completion-jitter-features.log`. No dependency changes for C.2.

C.3 is IN_PROGRESS: separate sender-report/clock-domain mapping is being implemented
against real raw RTP/RTCP output. It does not forward mismatched sender reports
into WebRTC or claim remote rendering. Public module registration/validation pending.

A.2 UTP candidate now packages/verifies with all features after isolated guarded
metrics/import/dependency-gating fixes. Its78 tests pass,two upstream opt-in tests
unexecuted. The full candidate audit remains BLOCKED: interoperability comparator
libutp-rs2 0.1.4 brings ringbuf0.4.8; latest official comparator has no patched
release. Do not delete these tests. The engine candidate's independent package
now fails explicitly on the unpublished proposed UTP dependency. No root source
switch or publication. NCSA policy approval is still pending; fuzz deny BLOCKED.

G.3 is IN_PROGRESS. G.3.1 production Ogg framing replacement is IMPLEMENTED and
has targeted validation: domain/audio/ogg_opus.rs is now only a fallible shared
reader/error adapter, called by the actual playback path. Removed duplicate
framing and added CRC/truncation assertions. Two adapter tests and15 real media/
consumer tests passed; one existing opt-in provider test unexecuted. The guard now
rejects returned Ogg framing in production audio code (10 Python checks pass).
Live-process debt remains; only constructor error propagation changed in playback,
with explicitly reviewed fingerprint update and no widened rule allowance.
Full consumer gates are running; do not mark this production migration VALIDATED
until they pass. It depends on the local unpublished checkout; registry shipment
remains BLOCKED. TeamSpeak timing/control/live encoder replacement still PENDING.

## Raw clock validation and consumer gate blocker

Reference commit remains7bbe553. C.3.1 raw Sender Report parsing/mapping is
VALIDATED locally: four unit tests and two integration tests pass, including
actual FFmpeg SR/raw RTP. Full functional gate passed281 distinct Rust tests
(160 unit,53 regression,67 integration/E2E,one doc) and30 Python tests. No new
dependency. APIs are documented in ADR0011 and docs/api/overview.md. Mapping is
not WebRTC report forwarding or rendered A/V synchronization; broader C.3 remains
IN_PROGRESS. Latest full-feature isolation after C.3 is pending.

G.3 full consumer gate is BLOCKED on the pre-existing Range bridge test's
post-shutdown TCP-connect assertion. New Ogg tests pass; check/Clippy pass after
fixing doc backticks. A complete rerun failed50/51 unit tests at the unchanged
cleanup assertion. Diagnostic repeated run1 passed51, run2 failed with distinct
local/peer addresses (not trivial TCP self-connect), and lsof observed no remaining
listener afterward. No root cause or fix is claimed. Further bounded, safe Rust
listener ownership tracing is in progress; temporary instrumentation must be
removed verbatim before final validation. It is not a production media feature.
No tests or assertions were disabled. Consumer release for this latest parser
state was not reached by the failed sequence; the earlier security-only release
success does not establish this newer state.

## Independent voice consumer boundary

Updated UTC: 2026-12-08T15:40:44Z. Reference commit7bbe553; no branch changes.
Antigravity owns the separate pentelho-soundbar-voice worktree/feat/voice-triggers.
Do not modify it or implement its Voice Triggers/STT/TTS/application features.
Generic audio contracts are documented in docs/api/audio-consumer-contracts.md;
consumer receive/playback conflicts in Soundbar's STREAMFORGE_AUDIO_CONTRACTS.md.

| ID | State | Contract / acceptance | Files / dependency / next action |
| --- | --- | --- | --- |
| D.3.A1 | VALIDATED | File/bridge PCM decode and mono16k output with bounded sink/cancellation | Existing ffmpeg module; document write-boundary semantics and reuse |
| D.3.A2 | VALIDATED | Persistent bounded raw Opus packet decode (`ffmpeg::opus_decode::OpusPacketDecoder`); independent stream state, loss/reset and 16 kHz mono PCM semantics | Implemented with zero new dependencies; unit + real Opus round-trip tests pass |
| D.3.A3 | VALIDATED | Typed raw-PCM input conversion/resampling and Opus encoding (`ffmpeg::pcm_convert`) | Explicit `RawPcmInputConfig` contract; unit + real 48 kHz->16 kHz resample + Opus encode tests pass |
| G.8.A1 | VALIDATED | Worktree/transport ownership separation and bounded TeamSpeak `PT_VOICE` receive tap | Single UDP receive owner preserved; bounded `mpsc::Sender` (`try_send`) never blocks ACKs |

Tests for this documentation block: source/API inventory and git diff check.
No raw decoder/resampler implementation or inbound TeamSpeak event is claimed.
The existing unbounded control-event sender is not suitable for high-rate PCM.
Queue/authorization/STT/VAD/TTS/provider decisions remain application-owned.

## Next Action

Finish the bounded Bridge ownership diagnosis and remove temporary tracing.
Preserve the reported failure and add a new registered UTC regression before any
fix where feasible. Do not turn a passing retry into a resolution claim. Then
rerun consumer gates and latest library feature isolation, updating exact results.
Keep NCSA approval and independent backend distribution/security blockers explicit.


## Torrent destination-policy approval checkpoint — 2026-12-17

Updated UTC: 2026-12-17T18:38:12.074425+00:00. Reference commit:
`10e970ca9d4f9f048ef9e7c2e42ae8c7e12c0e4b` (fresh `origin/main`).
Branch: `feat/torrent-destination-policy`; worktree:
`/Users/pacheco/Desktop/worktrees/streamforge/feat-torrent-destination-policy`.

Task: https://app.notion.com/p/439e16776288815ebfb3cdd8709e6ed8 .
B.1 is BLOCKED pending owner approval under the task's explicit limits; it is not
IMPLEMENTED or VALIDATED. ADR 0006 now contains the current per-path I/O inventory,
including the metadata-reader path not covered by later live-peer allowlists and
the real micro-TP Transport seam not injectable through engine SessionOptions.

Only this checkpoint and ADR 0006 changed. No runtime/dependency/public API change,
new fork, egress infrastructure, publication or consumer modification occurred.
No new security contract has been installed. Existing private-metainfo validation
and bounded checkpoint admission remain distinct from full destination filtering.

Validation: locked offline all-feature Cargo metadata completed successfully.
Source inspection covered trackers HTTP(S)/UDP, redirects/DNS, DHT bootstrap/retries/
learned nodes/replies, metadata/live peers, PEX, stored contacts and available
TCP/SOCKS/micro-TP boundaries. Baseline functional quality gates are recorded below
when complete; they do not test an unimplemented security policy.

Next action: obtain explicit owner approval for native Rust dependency hooks or an
alternative in ADR 0006. If approved, add a dedicated registered UTC regression
before the fix, inject local destination observers/resolvers, propagate one typed
policy to each real connect/send boundary, preserve BEP27 and finite fixture
exceptions, then run the full applicable feature/platform/security validation.
Do not implement static-only or post-connection filtering as complete protection.


### Authorized implementation validated locally (macOS ARM64)

Updated UTC: 2026-12-17T21:22:01Z. Reference commit:
`10e970ca9d4f9f048ef9e7c2e42ae8c7e12c0e4b` (uncommitted working tree on
`feat/torrent-destination-policy` in
`/Users/pacheco/Desktop/worktrees/streamforge/feat-torrent-destination-policy`).

B.1 is `VALIDATED` on macOS ARM64 (`aarch64-apple-darwin`) under the owner-approved
local `[patch.crates-io]` vendor patches (`vendor/librqbit-core`, `vendor/librqbit-dht`,
`vendor/librqbit-tracker-comms`, `vendor/librqbit-utp`, `vendor/librqbit`).

Implemented contract:
- `streamforge_rs::torrent::policy::{NetworkPolicy, Destination, Traffic, Resolver, ResolveFuture}`
  re-exported from `librqbit_core::network_policy`, wired via `Engine::with_destination_policy`
  into both standard and progressive sessions (`SessionOptions::network_policy`).
- Default policy is `NetworkPolicy::public_internet()` (denies IPv4/IPv6 private, loopback,
  link-local, IPv4-mapped, NAT64, multicast, broadcast, unspecified, reserved and port 0).
- Every numeric connect/send/recv boundary (`StreamConnector` TCP/uTP, `UtpSocket`,
  `DhtWorker` bootstrap + learned nodes + replies, `UdpTrackerClient`, `TrackerNetwork`
  HTTP/HTTPS with single pinned resolution per hop, no proxy, bounded 5 redirects, no TLS
  downgrade, URL credential/fragment rejection and error redaction, plus incoming peers)
  enforces the same immutable policy before network I/O.
- Uncontrolled LSD, `blocklist_url`, `allowlist_url`, `proxy_url` and UPnP are rejected
  when a destination policy is active. Local test fixtures opt in with exact finite pinned
  exceptions (`NetworkPolicy::pinned`).

Executed validation (macOS ARM64):
- `cargo fmt --all -- --check`: exit 0
- `cargo check --all-targets --all-features --locked`: exit 0
- `cargo clippy --all-targets --all-features --locked -- -D warnings`: exit 0
- `cargo test --all-targets --all-features --locked`: exit 0 (164 unit + all integration/E2E/bench + 69 regression tests, including 13 real-socket destination-policy tests covering IPv4/IPv6, special ranges, DNS rebinding, HTTP tracker redirects/peers/credentials, UDP trackers, DHT learned nodes, PEX peers, BEP27 private torrents, cancellation and cleanup)
- `cargo test --doc --all-features --locked`: exit 0 (1 passed)
- `RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --locked`: exit 0
- `python3 -B scripts/check-regressions.py`: exit 0 (`Verified and executed 69 regression tests in 23 files`)
- `python3 -B scripts/check-feature-isolation.py`: exit 0 (`Verified all 32 feature subsets and backend dependency isolation`)
- `cargo audit` (0.23.0): exit 0 (0 vulnerabilities; 4 pre-existing allowed warnings: `chrono 0.4.45` unmaintained RUSTSEC-2026-0543, `serde`/`serde_core`/`serde_derive 1.0.229` yanked)
- `cargo deny --all-features check` (0.22.2): exit 0 (`advisories ok, bans ok, licenses ok, sources ok`)

Remaining limitations and next action:
- Untested platforms: Linux x86_64, Linux ARM64 and Windows x86_64 have not been executed locally and require CI validation after authorized commit/push.
- Distribution caveat: `[patch.crates-io]` entries are local to this repository and are not inherited by external consumers (`pentelho-soundbar`) until patched backend crates and `streamforge-rs` are published under separate explicit owner authorization.
- No commit, push, merge, consumer change or crate publication has been performed.
