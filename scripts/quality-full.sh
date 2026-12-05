#!/usr/bin/env bash
set -euo pipefail

bash scripts/quality.sh
bash scripts/security.sh
bash scripts/package.sh "$@"
