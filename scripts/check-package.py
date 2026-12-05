#!/usr/bin/env python3
"""Verify a single self-contained archive and compile its packaged targets."""
import argparse
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parent.parent


def normalize_package_paths(listed: str) -> set[str]:
    """Normalize Cargo package paths across supported platforms."""
    return {
        path.replace("\\", "/")
        for path in listed.splitlines()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-dirty", action="store_true", help="Local uncommitted validation only; never used in release CI")
    args = parser.parse_args()
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text())
    package = manifest["package"]
    if package["name"] != "streamforge-rs" or package["license"] != "MIT" or package.get("publish") is False:
        raise SystemExit("Expected publishable MIT package streamforge-rs")
    if "workspace" in manifest:
        raise SystemExit("Root manifest must not be a multi-package workspace")
    for section in ["dependencies", "dev-dependencies", "build-dependencies"]:
        if any(isinstance(dep, dict) and "path" in dep for dep in manifest.get(section, {}).values()):
            raise SystemExit("Root package contains a path dependency")
    dirty = ["--allow-dirty"] if args.allow_dirty else []
    listed = subprocess.check_output(["cargo", "package", "--list", "--locked", *dirty], cwd=ROOT, text=True)
    files = normalize_package_paths(listed)
    required = {"LICENSE", "README.md", "THIRD_PARTY_NOTICES.md", "licenses/MPL-2.0.txt",
                "licenses/CDLA-Permissive-2.0.txt", "src/lib.rs", "tests/regression/mod.rs"}
    for kind in ["test", "example", "bench"]:
        required.update(target["path"] for target in manifest.get(kind, []))
    for module in ["core", "http", "torrent", "ffmpeg", "rtp", "webrtc"]:
        required.add(f"src/{module}/mod.rs")
    if required - files:
        raise SystemExit(f"Package omits required files: {sorted(required - files)}")
    if any(file.startswith(("crates/", "fuzz/", ".github/", "target/")) for file in files):
        raise SystemExit("Package contains a legacy crate or development artifact")
    subprocess.run(["cargo", "package", "--all-features", "--locked", *dirty], cwd=ROOT, check=True)
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1", "--locked"], cwd=ROOT, text=True))
    archive = Path(metadata["target_directory"]) / "package" / f'{package["name"]}-{package["version"]}.crate'
    with tempfile.TemporaryDirectory(prefix="streamforge-rs-package-") as temporary:
        with tarfile.open(archive) as packaged:
            packaged.extractall(temporary, filter="data")
        extracted = Path(temporary) / f'{package["name"]}-{package["version"]}'
        subprocess.run(["cargo", "check", "--all-targets", "--all-features", "--locked",
                        "--manifest-path", str(extracted / "Cargo.toml")], check=True,
                       env=__import__("os").environ | {"CARGO_TARGET_DIR": str(Path(metadata["target_directory"]) / "package-target-check")})
    print(f"Verified one self-contained crate archive: {archive.name}")


if __name__ == "__main__":
    main()
