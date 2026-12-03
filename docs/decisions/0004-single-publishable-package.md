# ADR 0004: One publishable package with feature-gated modules

Status: accepted. Date: 2026-12-03. Supersedes the multi-package organization in
ADR 0001; the resource, cancellation and security contracts remain unchanged.

Publish one original MIT-licensed package, `streamforge-rs` version 0.1.0. Rust
imports use `streamforge_rs`. The repository remains
https://github.com/PacLeonardo97/streamforge. No repository or GitHub setting is renamed.

Move foundational contracts into `src/core/mod.rs`, always available. Preserve root
reexports and the `StreamForge`/`Builder` types. Gate `http`, `torrent`, `ffmpeg`,
`rtp`, and `webrtc` modules with independent features and optional backend
dependencies. Default features are empty; `full` enables all five. Core cannot
import optional implementations. Modules use `crate::core` for shared contracts.
The external WebRTC dependency is aliased `webrtc-backend` to disambiguate it from
the public module. The library does not expose that dependency's types.

Root `http` is the HTTP(S) source adapter. The existing `torrent::http` bridge is
kept under the torrent feature and does not force the root http feature. RTP uses
core/Tokio contracts without requiring a backend crate. Hardware/process policies,
reader seekability and all runtime behavior are preserved by the move.

Integration, E2E, regression, example and benchmark targets are explicitly registered
in the root manifest. All timestamped regressions remain permanent. The optional
libFuzzer development harness has a separate non-publishable manifest pointing at
the root package; it is excluded from the published archive. No old internal crates
or path dependencies remain in the public package. The archive includes its source,
all registered targets/fixtures, MIT license and reviewed third-party notices.

Publication is an explicit manual action. A tag on main ancestry, complete native
CI, existing prod reviewer protections, version/name availability checks, package
verification and a publish dry run precede the publishing job. That job alone can
access CARGO_REGISTRY_TOKEN. A workflow-wide concurrency group serializes releases.
No advisory ignores or disabled security checks are introduced by this decision.
