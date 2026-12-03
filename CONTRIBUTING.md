# Contributing

Read AGENTS.md and the architecture decisions before changing code. Use English
source, documentation and Conventional Commits. Do not commit or push without
owner authorization. Implementation status and test claims must stay accurate.

Run `bash scripts/quality.sh`. Media/network tests are deterministic and local;
missing FFmpeg or FFprobe is a failure. Each user-reported bug gets a new UTC-named
file in tests/regression, registered in mod.rs, with a reproducible report and
behavior assertions. Run scripts/check-regressions.py; never ignore regressions.

Do not add advisory ignores or license exceptions to get green gates. Publication,
reference source reuse, project licensing and release approval require the owner's
explicit decision. Current upstream security findings must be addressed before a
release can be approved.
