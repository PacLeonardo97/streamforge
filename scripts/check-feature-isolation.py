#!/usr/bin/env python3
"""Check every feature subset and ensure disabled backends are absent from consumers."""
import itertools
import json
import subprocess

features = ["http", "torrent", "ffmpeg", "rtp", "webrtc"]
backend = {"reqwest": {"http", "torrent"}, "librqbit": {"torrent"},
           "streamforge-librqbit": {"torrent"},
           "ac-ffmpeg": {"ffmpeg-native"},
           "webrtc": {"webrtc"}, "serde_json": {"ffmpeg", "webrtc", "torrent"},
           "uuid": {"torrent", "webrtc"}}
# Some upstream crates use JSON/UUID internally. Exact absence is required only
# for the transport and native-media implementations, using Cargo's normal dependency graph.
for count in range(len(features) + 1):
    for combination in itertools.combinations(features, count):
        selected = set(combination)
        args = ["--no-default-features", "--locked"]
        if combination:
            args += ["--features", ",".join(combination)]
        subprocess.run(["cargo", "check", "--lib", *args], check=True)
        tree = subprocess.check_output(["cargo", "tree", "--edges", "normal", "--prefix", "none", *args], text=True)
        names = {line.split()[0] for line in tree.splitlines() if line.strip()}
        for package in ["reqwest", "librqbit", "streamforge-librqbit", "ac-ffmpeg", "webrtc"]:
            if not (selected & backend[package]) and package in names:
                raise SystemExit(f"disabled backend {package} present for features {combination}")
metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1", "--locked"], text=True))
if len(metadata["workspace_members"]) != 1 or metadata["packages"][0]["name"] != "streamforge-rs":
    raise SystemExit("expected exactly one root package named streamforge-rs")
if any(dep.get("path") for dep in metadata["packages"][0]["dependencies"]):
    raise SystemExit("publishable package has a path dependency")
print("Verified all 32 feature subsets and backend dependency isolation")
