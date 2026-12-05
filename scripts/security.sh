#!/usr/bin/env bash
set -euo pipefail

cargo audit
cargo deny --all-features check
