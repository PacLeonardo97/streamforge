#!/usr/bin/env bash
set -euo pipefail
cargo check --lib --locked
cargo test --locked
cargo check --lib --no-default-features --locked
cargo test --no-default-features --locked
for feature in http torrent ffmpeg rtp webrtc full; do
  cargo check --lib --no-default-features --features "$feature" --locked
  cargo test --no-default-features --features "$feature" --locked
done
cargo check --all-targets --all-features --locked
python3 scripts/check-feature-isolation.py
