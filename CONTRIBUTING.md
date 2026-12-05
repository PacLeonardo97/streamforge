# Contributing to streamforge-rs

Original contributions are MIT licensed. Preserve third-party attribution and
license requirements; see LICENSE and THIRD_PARTY_NOTICES.md. All source, comments,
documentation and Conventional Commits must be English. No commit or push is
implied by an implementation request.

Read AGENTS.md and ADR 0004. This is one Cargo package with an always-available core
and five optional modules. Keep backend dependencies optional, preserve ownership
and cancellation contracts, and never replace working behavior with placeholders.

For ordinary local work that does not change dependencies, run the applicable
functional commands in AGENTS.md. Dependency changes additionally require its
Dependency Security and Admission Policy, including refreshed `cargo audit` and
`cargo deny --all-features check` results. Use cargo-audit 0.23.0 and cargo-deny
0.22.2, matching CI; verify existing installations before installing.

`bash scripts/quality.sh` is the complete CI/release validation and always includes
security checks. Existing CI/release requirements are unchanged; do not invoke
extra local dependency audits by default for graph-unchanged source or docs work.
Media/network tests are deterministic and local;
missing FFmpeg/FFprobe is a failure. Each user-reported bug needs a permanent UTC
file under tests/regression and explicit registration in mod.rs. Run the regression
checker; never ignore or remove tests to obtain green checks.

No advisory ignore or licensing exception may be added merely to make CI pass.
MPL-2.0 and CDLA-Permissive-2.0 were reviewed with their source/notice obligations
preserved; project MIT licensing does not override dependency licenses. Report
upstream blockers accurately. Publishing and public GitHub Releases require an
explicitly approved release action; follow docs/releasing.md.
