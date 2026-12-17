# AGENTS.md — streamforge-rs

## Mission and scope
Build a production-grade, asynchronous, modular Rust media streaming toolkit. Keep it independent of SoundBot, TeamSpeak, application databases, authentication, UI and application-specific signaling. All source code, comments, documentation, identifiers, errors and commits must be in English. User-facing conversation may be in the user's language.

## Mandatory workflow
1. Read this file, relevant ADRs, existing code and tests before changing anything.
2. Identify affected contracts, resource ownership, security boundaries and failure modes. Preserve existing behavior unless explicitly authorized to change it.
3. Implement real functionality, not placeholders, mock-only implementations, TODOs or silent fallbacks. Never claim unsupported capabilities.
4. Add unit, integration and end-to-end tests appropriate to the change. Run all applicable quality gates before declaring completion or pushing.
5. Report commands actually run, results, untested platforms, limitations and remaining risks. Never fabricate passing tests. Do not commit or push without authorization.

## Architecture
- One publishable package: `streamforge-rs`, Rust library identifier `streamforge_rs`, MIT licensed original code. Repository URL remains https://github.com/PacLeonardo97/streamforge.
- `core`: always-available typed contracts, errors, async readers, cancellation, budgets, events and lifecycle. No dependencies on optional modules.
- `http` (`http` feature): allowlisted/pinned HTTP(S) source provider. Sequential inputs remain explicitly modeled.
- `torrent` (`torrent` feature): librqbit integration, metadata, readers, storage and `torrent::http` Range bridge. The bridge remains available without the root `http` feature.
- `ffmpeg` (`ffmpeg` feature): external FFmpeg/FFprobe process management and media operations.
- `rtp` (`rtp` feature): packet parsing, continuity and pacing.
- `webrtc` (`webrtc` feature): generic peer publishing and lifecycle; signaling stays consumer-owned.
- Root builders orchestrate enabled modules. `default = []`; `full` enables all five optional features. Backend dependencies must remain optional. No legacy internal packages or path dependencies.
- Prefer typed configuration, explicit ownership, Tokio async I/O, bounded channels, structured tracing and cancellation tokens. No unsafe in project code unless explicitly approved and documented. No blocking I/O on async executor threads. Avoid panics in library runtime paths.
- Public APIs must document errors, cancellation, ownership, seekability and resource limits. Use SemVer and ADRs for significant decisions.

## Bug regression protocol — mandatory, no exceptions
Every user-reported bug requires a NEW dedicated regression test file, even if related tests already exist. Never replace this requirement with editing an existing test. Create it before the fix whenever possible and reproduce the failure on the old implementation. If reproduction is blocked, record evidence and the blocker; do not claim reproduction or resolution. Add the best deterministic test possible and retain the original report in the test header without secrets or personal data.

Naming: `YYYYMMDD_HHMMSS_<lowerCamelCaseDescription>.rs`, using actual UTC time at file creation, e.g. `20261203_203045_ajusteRtcLag.rs`. Use a distinct timestamp for collisions. The description should be English for new tests (e.g. `20261203_203045_fixRtcLag.rs`); the Portuguese example illustrates the requested convention. Test function names remain snake_case.

Store files under `tests/regression/` at repository root. The root package must register a Cargo integration test target `regression` pointing to `tests/regression/mod.rs` (or an equivalent verified explicit target). Register every new file with `#[path = "20261203_203045_fixRtcLag.rs"] mod regression_20261203_203045_fix_rtc_lag;`. Never rely on Cargo automatically discovering nested test files. Add an automated check that every regression file is registered and executed; reject orphaned files, ignored regression tests and duplicate registrations. Lower-level crate tests may supplement but never replace the dedicated file.

Each regression records bug symptom, expected behavior, reproduction conditions and assertions. Prefer local fixtures, controlled clocks and local network peers. Assert behavior rather than implementation details. Run the targeted test, verify red before fix when feasible, then green after fix, then full suite. Keep regression files permanently; never weaken or delete tests to obtain green results without explicit approval. For live-only bugs, use deterministic fault injection plus separately documented live validation. Never embed copyrighted media, real credentials or third-party private magnets.

## Required coverage
- Core: lifecycle, cancellation, timeouts, backpressure, error propagation, resource exhaustion, concurrent use and cleanup.
- Torrent: hex/base32 BTIH, malformed magnets, trackerless discovery, metadata timeout/recovery, multi-file selection, piece verification, seek, concurrent readers, cache eviction and oversize chunks, RAM/disk quotas, HTTP GET/HEAD and 200/206/416 including suffix/open-ended ranges, disconnects, cleanup, private torrent policy and malicious paths.
- FFmpeg: missing binaries, invalid media, metadata, audio-only/video-only, remux/transcode, seek, pause/resume, stderr/stdout limits, subprocess failure/cancellation/reaping, hardware capability detection and software fallback.
- RTP: packet parsing, malformed packets, wraparound, timestamps, sequence continuity across seek/restart, pacing, loss/reordering and A/V sync.
- WebRTC: SDP offer/answer, ICE candidates, local peer connection, tracks, RTCP, viewer limits, slow consumers, disconnect/reconnect and cleanup.
- End-to-end: local seeded legal torrent -> HTTP Range -> FFprobe -> FFmpeg -> RTP -> local WebRTC receiver; also local file inputs and cancellation at each stage.
- Performance: startup latency, seek latency, throughput, CPU, RSS, temporary disk, A/V drift and long-running resource stability. Record hardware, fixture, configuration and measurement method; do not invent universal thresholds.

## Security and resource policy
Treat all input as untrusted. Enforce configurable budgets for RAM, temporary disk, peers, files, metadata, processes, connections, output queues and timeouts. Distinguish logical cache bytes from process RSS and physical disk use. Reject oversized chunks; account for allocation overhead where relevant. Enforce path containment, SSRF protections, DNS rebinding defenses, protocol allowlists and safe argument passing without shell interpolation. Respect private torrent restrictions; do not enable DHT for private torrents. Bind HTTP bridge to loopback by default, restrict access and validate ranges. Do not log secrets, tracker credentials or TURN credentials. Ensure shutdown cancels tasks, releases sockets, reaps children and removes owned temporary data. Do not delete user-owned files. Do not install a global TLS crypto provider silently in a library; document/configure provider selection.

## Quality gates
Run applicable functional checks from repository root, with the pinned toolchain and installed tools:
```sh
cargo fmt --all -- --check
cargo check --all-targets --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-targets --all-features --locked
cargo test --doc --all-features --locked
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --locked
```
Dedicated local dependency security validation is conditional on the current task's dependency changes, as defined below. When triggered, refresh the advisory database and run `cargo audit` and `cargo deny --all-features check`; include separate checked-in development lockfiles when affected. Ordinary source, refactoring, documentation and bug-fix tasks that leave the dependency graph unchanged do not require these additional local audit commands.

`scripts/quality-full.sh` remains the complete local quality gate, including unconditional security checks. CI, scheduled security and release jobs must continue running their existing security gates regardless of whether a change modifies dependencies. For ordinary local work, run the applicable functional commands above rather than invoking the complete CI script solely as a default. An explicitly requested complete CI/release validation still includes all security checks.

Use cargo-audit 0.23.0 and cargo-deny 0.22.2, matching CI. Check versions and PATH before installing; do not duplicate an already available required version. No Git hooks or additional validation framework are required. Determine the trigger from changes made by the current task, including dependency features/sources and lockfile resolution; unrelated pre-existing changes do not by themselves turn a documentation task into a dependency task.

The initial dependency-governance remediation requires a complete audit even if it ultimately retains the existing graph. Existing unresolved findings remain documented blockers, not implicit owner-approved exceptions or permission to recommend committing or pushing unresolved dependency changes.

Also test default, no-default and individual supported feature combinations (cargo-hack or explicit matrix), run regression registration check, deterministic E2E tests, relevant benchmarks and fuzz smoke tests. If features are intentionally mutually exclusive, document and test every supported combination rather than pretending all-features is valid. CI must enforce zero compiler/clippy/rustdoc warnings, zero failing tests and no unapproved security/license exceptions. Install FFmpeg/FFprobe in media CI jobs; missing required binaries must fail those jobs, not silently skip. Live public-network tests must be opt-in and separate from deterministic CI. Test Linux x86_64, Linux ARM64, macOS ARM64 and Windows x86_64; report unsupported or unverified configurations. Hardware-specific acceleration requires real hardware validation; CPU fallback must be tested in CI. Use coverage reports and meaningful assertions; target at least 85% line coverage for owned core logic, with documented exceptions, not as a substitute for behavior tests.

## Dependency Security and Admission Policy — Mandatory

### Trigger conditions

The dedicated local dependency security validation is mandatory only when the current task:

- Adds a new dependency.
- Updates an existing dependency.
- Replaces an existing dependency.
- Changes dependency features or sources.
- Changes the resolved dependency graph in Cargo.lock.

This policy applies to direct, transitive, optional, development, build and platform-specific dependencies.

Do not execute additional dependency security validation for ordinary source code changes, refactoring, documentation changes or bug fixes that do not modify the resolved dependency graph.

Existing CI and release security gates remain mandatory and unchanged.

### Before introducing a dependency

The agent MUST:

1. Determine whether the dependency is actually necessary.
2. Verify whether existing dependencies or the Rust standard library already provide the required functionality.
3. Inspect the dependency's maintenance status.
4. Inspect known security advisories.
5. Verify license compatibility.
6. Verify compatibility with the project's pinned Rust toolchain.
7. Inspect the dependency's transitive dependency graph.
8. Inspect required features and disable unnecessary default features where appropriate.
9. Verify compatibility with supported operating systems and architectures.
10. Evaluate whether the dependency introduces unnecessary complexity or duplication.

Do not select a dependency exclusively because it is popular or has a recent release.

### After modifying dependencies

The agent MUST:

1. Update and validate Cargo.lock.
2. Inspect newly introduced and modified transitive dependencies.
3. Refresh the security advisory database.
4. Execute `cargo audit`.
5. Execute `cargo deny --all-features check`.
6. Verify compilation with all affected feature combinations.
7. Run relevant functional and regression tests.
8. Verify that the dependency does not break public API compatibility.
9. Report any remaining vulnerabilities, maintenance warnings or license issues.

The dependency modification is not complete until these validations have passed.

If a security check fails, resolve the underlying dependency issue before declaring the task complete.

### Security restrictions

Agents MUST NOT:

- Introduce dependencies with unresolved known security vulnerabilities.
- Ignore security advisories to make validation pass.
- Disable cargo-audit or cargo-deny.
- Weaken existing license policies.
- Force incompatible major dependency versions.
- Introduce unnecessary forks or patches.
- Silently accept abandoned or deprecated dependencies.
- Claim that a dependency is secure without performing the required validation.
- Recommend committing or pushing unresolved dependency changes.

Any exception requires explicit owner approval and documented technical justification.

### Dependency validation reporting

Whenever this policy is triggered, the agent MUST report:

- Dependency name.
- Previous version, when applicable.
- Selected version.
- Reason for the dependency change.
- Newly introduced transitive dependencies.
- Security audit result.
- License validation result.
- Maintenance status.
- Compilation and test results.
- Remaining limitations or risks.

When no dependency changes occur, this additional report and dedicated local dependency audit are not required.

## Releases and commits
Use English Conventional Commits 1.0.0, imperative mood, no trailing period. Examples: `feat(torrent): add bounded range streaming`, `fix(rtp): preserve timestamps across seek`. Run tests, type checking and lint before push. Never rewrite history or bypass branch protection without explicit authorization. Pin CI actions to reviewed immutable SHAs where practical; use least privilege. Publish only after license/dependency review, package dry runs, documentation and explicit owner approval. Do not publish secrets or source copied without permission. Keep CHANGELOG and public API compatibility current.

## Definition of done
All requested behavior implemented, applicable tests pass, each reported bug has its own registered regression file, documentation and examples match real APIs, resource/security implications reviewed, and actual validation results reported. No false claims of production readiness.

## Controlled release
Original project code is MIT licensed; third-party licenses remain separate.
Use the existing `prod` environment and `CARGO_REGISTRY_TOKEN` secret unchanged.
Only a manually dispatched `vX.Y.Z` tag on main ancestry may publish after required
quality gates and environment approval. Never execute real cargo publication or
create a public GitHub Release during implementation without explicit approval.


## CI/CD Performance and Release Reuse

- Run functional CI on Linux x86_64, Linux ARM64, macOS ARM64 and Windows x86_64.
- Run CI, security and package validation on pull requests and pushes to main.
- Cancel superseded pull request runs without cancelling active releases.
- Cache Cargo dependencies and compatible compilation artifacts.
- Isolate caches by operating system, architecture, toolchain and dependency graph.
- Cache pinned cargo-audit and cargo-deny binaries, not advisory databases.
- Never treat a cache hit as proof that a quality gate passed.
- Run the complete feature isolation matrix and package validation on Linux x86_64.
- Reuse successful workflow results only for the exact release commit SHA.
- Require successful main push runs for CI, security and package validation.
- Reject missing, pending, failed, cancelled or mismatched workflow results.
- Recheck dependency security before publication.
- Do not repeat the four-platform functional matrix during publication.
- Run exactly one cargo publish dry run in the release workflow.
- Preserve manual prod approval and owner self-approval.
- Never cache registry tokens or other credentials.
- Never bypass required checks to improve execution time.
- Pin third-party CI actions to reviewed immutable commit SHAs.
- Report cold-cache and warm-cache timings separately.

### Release evidence integrity

- Validate every required job in the exact workflow run attempt.
- Require all four native platform jobs, the security job and the package job.
- Reject incomplete, duplicate, missing, skipped or unsuccessful jobs.
- Verify the checked-out commit before running release security checks.
- Isolate non-PR concurrency groups by workflow run.
- Share dependency download caches between package validation and publication.
- Never restore compiled target artifacts in the privileged publishing job.

## Media Infrastructure Ownership

- Streamforge is the single source of truth for generic media infrastructure.
- The application must consume public Streamforge APIs instead of duplicating their implementation.
- Generic media capabilities missing from Streamforge must be implemented in Streamforge rather than permanently duplicated in the application.
- TeamSpeak-specific signaling and business rules must remain in the application.
- Direct dependencies on underlying media engines require explicit architectural justification.
- Legacy implementations must be removed after successful migration.
- Silent fallbacks to replaced implementations are prohibited.
- Media infrastructure changes must preserve existing behavior and security guarantees.
- Architectural boundary checks must pass in CI.
- Publishing a new Streamforge version requires explicit user authorization.

Migration status and temporary capability gaps are tracked in
the consumer audit in the Soundbar repository.
Existing gaps are migration debt, not authorization to add parallel implementations.

## Media completion checkpoint — mandatory

During the media infrastructure completion initiative, maintain
`docs/architecture/completion-roadmap.md` as the versioned execution checkpoint.
Update affected phase/subphase states immediately after each implementation and
validation block. Record dependencies, files, acceptance criteria, actual commands
and results, blockers, architectural decisions, next action, reference commit and
UTC update time. Use PENDING, IN_PROGRESS, IMPLEMENTED, VALIDATED, BLOCKED or
NOT_APPLICABLE honestly. Keep a concrete `Next Action` section so interrupted work
can resume from this document, current code and applicable AGENTS.md instructions.
Historical test counts are not current validation. Preserve unrelated rules.

## Mandatory Git Worktree Policy

- Never create Git worktrees under `/tmp`, `/private/tmp`, `/var/folders`, `$TMPDIR`, or any other temporary directory.
- All agent-created worktrees must reside under `$HOME/Desktop/worktrees/<repository-name>/<branch-name>`.
- Replace `/` in branch names with `-` when generating directory names.
- Always inspect `git worktree list` before creating a new worktree.
- Reuse existing worktrees when appropriate.
- Never create duplicate worktrees for the same branch.
- Report the absolute worktree path before starting implementation.
- Never remove worktrees containing uncommitted changes or active agent sessions.
- After an approved merge, remove the corresponding worktree safely and prune obsolete Git metadata.
- Never modify the primary repository working directory when assigned to an isolated worktree.