#!/usr/bin/env python3
"""Reject orphaned, duplicate, ignored or undiscoverable regression tests."""
import pathlib
import re
import subprocess
import sys

root = pathlib.Path(__file__).resolve().parent.parent
folder = root / "tests/regression"
registry = (folder / "mod.rs").read_text()
entries = re.findall(r'#\[path\s*=\s*"([^"]+)"\]\s*mod\s+(\w+)\s*;', registry)
files = {str(p.relative_to(folder)) for p in folder.rglob("*.rs") if p != folder / "mod.rs"}
# Support modules outside the regression directory contain no registered tests;
# the executable discovery comparison below rejects tests hidden in such modules.
entries = [(p, m) for p, m in entries if not p.startswith("../")]
paths = [p for p, _ in entries]
modules = [m for _, m in entries]
errors = []
if set(paths) != files:
    errors.append(f"registration mismatch: files={sorted(files)}, registrations={sorted(paths)}")
if len(paths) != len(set(paths)) or len(modules) != len(set(modules)):
    errors.append("duplicate file or module registration")
expected = set()
for filename, module in entries:
    if not re.fullmatch(r"\d{8}_\d{6}_[a-z][A-Za-z0-9]*\.rs", filename):
        errors.append(f"invalid regression filename: {filename}")
    path = folder / filename
    if not path.is_file():
        continue
    text = path.read_text()
    if re.search(r"#\s*\[\s*(?:cfg_attr[^\]]*\bignore|ignore)\b", text):
        errors.append(f"ignored regression: {filename}")
    tests = re.findall(r"#\[(?:tokio::)?test(?:\([^\]]*\))?\]\s*(?:async\s+)?fn\s+(\w+)\s*\(", text)
    if not tests:
        errors.append(f"no test functions: {filename}")
    expected.update(f"{module}::{test}" for test in tests)
if errors:
    sys.exit("\n".join(errors))
verify_only = "--verify-only" in sys.argv[1:]
command = ["cargo", "test", "-p", "streamforge-rs", "--test", "regression", "--all-features", "--locked"]
listed = subprocess.run(command + ["--", "--list"], cwd=root, text=True, capture_output=True, check=True)
actual = {line.removesuffix(": test") for line in listed.stdout.splitlines() if line.endswith(": test")}
if actual != expected:
    sys.exit(f"executable discovery mismatch: expected={sorted(expected)}, actual={sorted(actual)}")
if verify_only:
    print(f"Verified registration and executable discovery of {len(expected)} regression tests in {len(files)} files")
else:
    subprocess.run(command, cwd=root, check=True)
    print(f"Verified and executed {len(expected)} regression tests in {len(files)} files")
