#!/usr/bin/env bash
set -euo pipefail

bash scripts/feature-matrix.sh
python3 scripts/check-package.py "$@"
