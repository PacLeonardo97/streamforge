#!/usr/bin/env bash
set -euo pipefail
cargo fmt --all -- --check
cargo check --all-targets --all-features --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-targets --all-features --locked
cargo test --doc --all-features --locked
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --locked
python3 scripts/check-regressions.py
python3 -m unittest discover -s scripts/tests -v
bash scripts/feature-matrix.sh
cargo audit
cargo deny --all-features check
python3 scripts/check-package.py
cargo publish --dry-run --all-features --locked
