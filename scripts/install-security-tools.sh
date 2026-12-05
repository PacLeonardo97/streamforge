#!/usr/bin/env bash
set -euo pipefail

install_tool() {
    local name="$1"
    local version="$2"
    local installed=""

    if command -v "$name" >/dev/null 2>&1; then
        installed="$("$name" --version)"
    fi

    if [[ "$installed" == "$name $version" ]]; then
        echo "Reusing $name $version"
    else
        cargo install --locked --force "$name@$version"
    fi
}

install_tool cargo-audit 0.23.0
install_tool cargo-deny 0.22.2
