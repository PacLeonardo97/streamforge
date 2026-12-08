#!/usr/bin/env python3
"""Prepare review-only backend crate candidates without changing the active graph."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import tomllib

ROOT = Path(__file__).resolve().parents[1]
UTP_REVISION = "06e1c53c8df6edb2830d6aab64a6d4bed8479908"
ENGINE_REVISION = "4309d38769ef93f6ee4f01a1ab147009a197fa8f"
EXCLUDED = {".git", ".github", ".cargo", ".cargo-ok", "target", "Cargo.lock", "Cargo.toml.orig"}


class CandidateError(ValueError):
    """Candidate preparation refused an unsafe or unexpected input."""


def transform_manifest(text: str, kind: str) -> str:
    """Retain features/library contracts while removing root-only overrides."""
    original = tomllib.loads(text)
    expected = "librqbit" if kind == "engine" else "librqbit-utp"
    if original["package"]["name"] != expected:
        raise CandidateError(f"expected upstream package {expected}")
    if original["package"].get("license") != "Apache-2.0":
        raise CandidateError("unexpected upstream license; review is required")
    new_name = "streamforge-" + expected
    expected_features = dict(original.get("features", {}))
    gate_metrics_dependency = kind == "utp" and "lazy_static" in original.get("dependencies", {})
    if gate_metrics_dependency:
        expected_features["export-metrics"] = [*expected_features["export-metrics"], "dep:lazy_static"]
    result = []
    section = ""
    skip = False
    for line in text.splitlines():
        if match := re.match(r"^\s*\[([^\[\]]+)\]\s*$", line):
            section = match[1]
            skip = section == "workspace" or section.startswith(("workspace.", "patch.", "replace."))
        if skip:
            continue
        if section == "package":
            if re.match(r"^name\s*=", line):
                line = f'name = "{new_name}"'
            elif re.match(r"^documentation\s*=", line):
                line = f'documentation = "https://docs.rs/{new_name}"'
            elif re.match(r"^repository\s*=", line):
                line = 'repository = "https://github.com/PacLeonardo97/streamforge"'
        if kind == "engine" and section == "dependencies.librqbit-utp" and re.match(r"^version\s*=", line):
            result.extend(['package = "streamforge-librqbit-utp"', 'version = "=0.7.0"'])
            continue
        if gate_metrics_dependency and section == "features" and re.match(r"^export-metrics\s*=", line):
            line = 'export-metrics = ["metrics", "dep:lazy_static"]'
        if gate_metrics_dependency and section == "dependencies" and re.match(r"^lazy_static\s*=", line):
            line = 'lazy_static = { version = "1.5.0", optional = true }'
        result.append(line)
    if kind == "utp" and "lib" not in original:
        result.extend(["", "[lib]", 'name = "librqbit_utp"'])
    rendered = "\n".join(result).rstrip() + "\n"
    candidate = tomllib.loads(rendered)
    if candidate.get("features", {}) != expected_features:
        raise CandidateError("transformation changed upstream features")
    if kind == "engine" and candidate.get("lib") != original.get("lib"):
        raise CandidateError("transformation changed upstream library exports")
    validate_manifest(candidate)
    if kind == "engine":
        dependency = candidate["dependencies"]["librqbit-utp"]
        if dependency.get("package") != "streamforge-librqbit-utp" or dependency.get("version") != "=0.7.0":
            raise CandidateError("engine transport dependency was not transformed")
    return rendered


def validate_manifest(manifest: dict) -> None:
    """Reject unpublished dependency sources or inherited workspace fields."""
    if any(key in manifest for key in ("workspace", "patch", "replace")):
        raise CandidateError("candidate retains workspace or patch configuration")

    def walk(node: dict) -> None:
        for key, value in node.items():
            if key in ("dependencies", "dev-dependencies", "build-dependencies"):
                for dependency in value.values():
                    if isinstance(dependency, dict) and any(source in dependency for source in ("git", "path", "workspace")):
                        raise CandidateError("candidate retains a Git/path/workspace dependency")
            if isinstance(value, dict):
                walk(value)
    walk(manifest)


UTP_FIXES = [
    ("src/stream_dispatch.rs", "$self.metrics.sent_bytes.increment(len as u64);",
     "$self.metrics.sent_bytes.increment((hlen + $segment_iter_item.payload_size()) as u64);"),
    ("src/congestion/cubic.rs", "    f64,\n", ""),
]


def patch_utp_candidate(destination: Path) -> None:
    """Apply reviewed fixes only to exclusively owned candidate source copies.

    Packet metrics include the actual UDP header and payload bytes, as passed to
    try_poll_send_to_vectored. The old len identifier was outside macro scope.
    """
    for relative, old, new in UTP_FIXES:
        path = destination / relative
        text = path.read_text()
        if text.count(old) != 1:
            raise CandidateError(f"UTP candidate patch context changed: {relative}")
        path.write_text(text.replace(old, new, 1))


def source_files(source: Path):
    """Walk source files without following links or copying build/Git artifacts."""
    for entry in sorted(source.iterdir()):
        if entry.name in EXCLUDED:
            continue
        if entry.is_symlink():
            raise CandidateError(f"source contains a symbolic link: {entry.name}")
        if entry.is_dir():
            yield from source_files(entry)
        elif entry.is_file():
            yield entry
        else:
            raise CandidateError(f"source contains a non-regular entry: {entry.name}")


def tree_digest(source: Path, files: list[Path]) -> str:
    digest = hashlib.sha256()
    for path in files:
        digest.update(path.relative_to(source).as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def prepare(output: Path, engine: Path, utp: Path, verify_revision: bool = True) -> dict:
    """Exclusively create a new directory; never remove or overwrite an existing one.

    Failures after directory creation intentionally retain partial output for review.
    """
    if ".." in output.parts:
        raise CandidateError("output path must not contain parent traversal")
    output = output.absolute()
    if output.exists() or output.is_symlink():
        raise CandidateError("output already exists; choose a new directory")
    if not output.parent.is_dir():
        raise CandidateError("output parent directory must already exist")
    sources = {"engine": engine.resolve(strict=True), "utp": utp.resolve(strict=True)}
    for source in sources.values():
        if output.resolve().is_relative_to(source):
            raise CandidateError("output must be outside both source trees")
    if verify_revision:
        revision = subprocess.check_output(["git", "-C", str(sources["utp"]), "rev-parse", "HEAD"], text=True).strip()
        if revision != UTP_REVISION:
            raise CandidateError("UTP checkout does not match the reviewed revision")
        dirty = subprocess.check_output(["git", "-C", str(sources["utp"]), "status", "--porcelain", "--untracked-files=no"], text=True)
        if dirty:
            raise CandidateError("UTP checkout has tracked modifications")
    planned = {}
    for kind, source in sources.items():
        files = list(source_files(source))
        if source / "LICENSE" not in files:
            raise CandidateError(f"{kind} source is missing LICENSE")
        if kind == "engine" and source / "STREAMFORGE-MODIFICATIONS.md" not in files:
            raise CandidateError("engine source is missing its modification notice")
        planned[kind] = (files, transform_manifest((source / "Cargo.toml").read_text(), kind))
    output.mkdir()  # Atomic/exclusive admission: a racing creator gets FileExistsError.
    provenance = {"schema_version": 1, "status": "review-only-not-published", "packages": []}
    for kind, source in sources.items():
        files, manifest = planned[kind]
        destination = output / ("streamforge-librqbit" if kind == "engine" else "streamforge-librqbit-utp")
        destination.mkdir()
        for path in files:
            target = destination / path.relative_to(source)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
        (destination / "Cargo.toml").write_text(manifest)
        if kind == "utp":
            patch_utp_candidate(destination)
        notice = (
            "# StreamForge backend distribution candidate\n\n"
            "This is a modified, review-only distribution candidate, not an official upstream release.\n"
            "Original code remains Apache-2.0; upstream copyright and notices are preserved.\n"
            "Changes: package/distribution metadata renamed; root-only patches/workspace removed.\n"
            "The engine additionally aliases the proposed registry transport package.\n"
            "Engine implementation/features are unchanged. UTP candidate fixes per-connection metrics byte-length scope, removes a deprecated import and gates lazy_static to its metrics feature.\n"
            "See the sibling PROVENANCE.json and existing modification notices for upstream origins.\n"
        )
        (destination / "STREAMFORGE-CANDIDATE.md").write_text(notice)
        package = tomllib.loads(manifest)["package"]
        provenance["packages"].append({
            "name": package["name"], "version": package["version"], "license": package["license"],
            "upstream_package": "librqbit" if kind == "engine" else "librqbit-utp",
            "upstream_repository": "https://github.com/ikatson/rqbit" if kind == "engine" else "https://github.com/ikatson/librqbit-utp",
            "upstream_revision": ENGINE_REVISION if kind == "engine" else UTP_REVISION,
            "source_tree_sha256": tree_digest(source, files),
            "candidate_manifest_sha256": hashlib.sha256(manifest.encode()).hexdigest(),
            "candidate_source_fixes": [item[0] for item in UTP_FIXES] if kind == "utp" else [],
            "revision_verified": verify_revision if kind == "utp" else False,
            "engine_modification_notice": "STREAMFORGE-MODIFICATIONS.md" if kind == "engine" else None,
        })
    (output / "PROVENANCE.json").write_text(json.dumps(provenance, indent=2) + "\n")
    # Each archive carries provenance independently of this parent directory.
    for package in provenance["packages"]:
        (output / package["name"] / "STREAMFORGE-PROVENANCE.json").write_text(json.dumps(package, indent=2) + "\n")
    return provenance


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory with an existing parent; never overwritten")
    parser.add_argument("--utp-source", type=Path, required=True, help="existing clean checkout at the reviewed Git revision")
    args = parser.parse_args()
    try:
        provenance = prepare(args.output, ROOT / "vendor/librqbit", args.utp_source)
    except (CandidateError, OSError, subprocess.CalledProcessError, tomllib.TOMLDecodeError) as error:
        parser.exit(1, f"Candidate preparation failed: {error}\n")
    print(json.dumps(provenance, indent=2))


if __name__ == "__main__":
    main()
