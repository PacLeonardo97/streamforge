#!/usr/bin/env bash
set -euo pipefail
cargo check -p streamforge --lib --no-default-features --locked
cargo test -p streamforge --no-default-features --locked
for feature in http torrent ffmpeg rtp webrtc; do
  cargo check -p streamforge --lib --no-default-features --features "$feature" --locked
  cargo test -p streamforge --no-default-features --features "$feature" --locked
done
cargo check -p streamforge --all-targets --all-features --locked
