#!/usr/bin/env python3
"""Fail-closed release preflight. This script never publishes or changes settings."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib
import urllib.error
import urllib.request
import urllib.parse

REPOSITORY = "PacLeonardo97/streamforge"
PACKAGE = "streamforge-rs"
ROOT = Path(__file__).resolve().parent.parent


class ReleaseError(Exception):
    """A release validation failure safe to display without credentials."""


def validate_version(version, manifest):
    if not re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)", version):
        raise ReleaseError("Version must be stable SemVer X.Y.Z without a v prefix")
    package = manifest["package"]
    if package["name"] != PACKAGE or package["version"] != version:
        raise ReleaseError("Requested version/package does not match Cargo.toml")
    if package.get("publish") is False or package.get("license") != "MIT":
        raise ReleaseError("Package must be publishable with license = MIT")
    if package.get("repository") != f"https://github.com/{REPOSITORY}":
        raise ReleaseError("Repository metadata must retain the existing GitHub URL")
    if "workspace" in manifest:
        raise ReleaseError("Release manifest must describe one package, not a workspace")


def git(*args, cwd=ROOT):
    return subprocess.check_output(["git", *args], cwd=cwd, text=True, stderr=subprocess.DEVNULL).strip()


def validate_ref(version, environment, cwd=ROOT):
    tag = f"v{version}"
    if environment.get("GITHUB_EVENT_NAME") != "workflow_dispatch" or environment.get("CONFIRM_PUBLISH") != "true":
        raise ReleaseError("Manual workflow dispatch with confirm_publish=true is required")
    if environment.get("GITHUB_REPOSITORY") != REPOSITORY:
        raise ReleaseError("Release is only permitted from the configured repository")
    if environment.get("GITHUB_REF") != f"refs/tags/{tag}":
        raise ReleaseError(f"Select the existing {tag} tag in Run workflow; branches cannot release")
    try:
        head = git("rev-parse", "HEAD", cwd=cwd)
        target = git("rev-parse", f"refs/tags/{tag}^{{commit}}", cwd=cwd)
        if head != target or head != environment.get("GITHUB_SHA"):
            raise ReleaseError("Checkout, selected workflow SHA and release tag do not match")
        subprocess.run(["git", "merge-base", "--is-ancestor", head, "refs/remotes/origin/main"], cwd=cwd,
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError as error:
        raise ReleaseError("Tag must exist and its commit must be on origin/main ancestry") from error


def fetch_json(url, token=None, missing_ok=False):
    headers = {"User-Agent": "streamforge-rs-release-preflight", "Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read(2 * 1024 * 1024 + 1)
    except urllib.error.HTTPError as error:
        if error.code == 404 and missing_ok:
            return None
        raise ReleaseError(f"Release service returned HTTP {error.code}; no publication is permitted") from error
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        raise ReleaseError("Release service unavailable; retry validation, do not bypass it") from error
    if len(body) > 2 * 1024 * 1024:
        raise ReleaseError("Release service response exceeds validation budget")
    try:
        return json.loads(body)
    except ValueError as error:
        raise ReleaseError("Invalid release service response") from error


def validate_registry(version, fetch=fetch_json):
    data = fetch(f"https://crates.io/api/v1/crates/{PACKAGE}", missing_ok=True)
    if data is None:
        print(f"{PACKAGE} has no existing crates.io package at validation time")
        return
    if not isinstance(data, dict) or not isinstance(data.get("versions"), list) or any(not isinstance(entry, dict) for entry in data["versions"]):
        raise ReleaseError("Registry response lacks a versions list")
    if any(entry.get("num") == version for entry in data["versions"]):
        raise ReleaseError(f"{PACKAGE} {version} already exists on crates.io; published versions cannot be overwritten")
    if data.get("crate", {}).get("repository", "").rstrip("/") != f"https://github.com/{REPOSITORY}":
        raise ReleaseError("Existing crate points to another repository; verify name ownership before releasing")
    print(f"{PACKAGE} {version} is not present; the publishing account must have owner permission")


def validate_environment(data):
    if not isinstance(data, dict) or data.get("name") != "prod":
        raise ReleaseError("Existing GitHub environment prod was not found")
    rules = [rule for rule in data.get("protection_rules", []) if rule.get("type") == "required_reviewers"]
    if not any(rule.get("reviewers") for rule in rules):
        raise ReleaseError("Configure prod Required reviewers in GitHub Settings before releasing")


REQUIRED_WORKFLOWS = {
    "ci.yml": {
        "media (ubuntu-24.04, x86_64-unknown-linux-gnu)",
        "media (ubuntu-24.04-arm, aarch64-unknown-linux-gnu)",
        "media (macos-15, aarch64-apple-darwin)",
        "media (windows-2022, x86_64-pc-windows-msvc)",
    },
    "security.yml": {"dependencies"},
    "package.yml": {"package"},
}


def validate_workflow_runs(data, sha, workflow):
    if not isinstance(data, dict):
        raise ReleaseError(f"Invalid workflow response: {workflow}")

    runs = data.get("workflow_runs")

    if not isinstance(runs, list) or not runs:
        raise ReleaseError(f"No main CI result for {workflow} at {sha}")

    run = runs[0]

    if not isinstance(run, dict):
        raise ReleaseError(f"Invalid workflow run: {workflow}")

    repository = run.get("head_repository")

    if (
        run.get("head_sha") != sha
        or run.get("head_branch") != "main"
        or run.get("event") != "push"
        or not isinstance(repository, dict)
        or repository.get("full_name") != REPOSITORY
    ):
        raise ReleaseError(f"Workflow identity mismatch: {workflow}")

    if run.get("status") != "completed":
        raise ReleaseError(f"Workflow is not completed: {workflow}")

    if run.get("conclusion") != "success":
        raise ReleaseError(f"Workflow did not succeed: {workflow}")

    run_id = run.get("id")
    attempt = run.get("run_attempt")

    if type(run_id) is not int or run_id <= 0:
        raise ReleaseError(f"Invalid workflow run ID: {workflow}")

    if type(attempt) is not int or attempt <= 0:
        raise ReleaseError(f"Invalid workflow attempt: {workflow}")

    return run


def validate_workflow_jobs(data, workflow):
    if not isinstance(data, dict):
        raise ReleaseError(f"Invalid jobs response: {workflow}")

    jobs = data.get("jobs")

    if not isinstance(jobs, list):
        raise ReleaseError(f"Missing workflow jobs: {workflow}")

    if data.get("total_count") != len(jobs):
        raise ReleaseError(f"Incomplete workflow jobs: {workflow}")

    expected = REQUIRED_WORKFLOWS[workflow]
    actual = set()

    for job in jobs:
        if not isinstance(job, dict):
            raise ReleaseError(f"Invalid workflow job: {workflow}")

        name = job.get("name")

        if not isinstance(name, str) or name in actual:
            raise ReleaseError(f"Invalid or duplicate job: {workflow}")

        actual.add(name)

        if (
            job.get("status") != "completed"
            or job.get("conclusion") != "success"
        ):
            raise ReleaseError(f"Required job did not succeed: {name}")

    if actual != expected:
        raise ReleaseError(
            f"Unexpected job matrix for {workflow}: "
            f"expected {sorted(expected)}, got {sorted(actual)}"
        )


def validate_ci(sha, token, fetch=fetch_json):
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ReleaseError("Invalid release commit SHA")

    if not token:
        raise ReleaseError("GitHub token is required to validate CI")

    query = urllib.parse.urlencode({
        "branch": "main",
        "event": "push",
        "head_sha": sha,
        "per_page": 1,
    })

    base = f"https://api.github.com/repos/{REPOSITORY}/actions"

    for workflow in REQUIRED_WORKFLOWS:
        url = f"{base}/workflows/{workflow}/runs?{query}"

        run = validate_workflow_runs(
            fetch(url, token=token), sha, workflow
        )

        run_id = run["id"]
        attempt = run["run_attempt"]

        jobs_url = (
            f"{base}/runs/{run_id}/attempts/"
            f"{attempt}/jobs?per_page=100"
        )

        validate_workflow_jobs(
            fetch(jobs_url, token=token),
            workflow,
        )

        print(
            f"Verified {workflow}, run {run_id}, "
            f"attempt {attempt}, commit {sha}"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--check-ref", action="store_true")
    parser.add_argument("--check-registry", action="store_true")
    parser.add_argument("--check-environment", action="store_true")
    parser.add_argument("--check-ci", action="store_true")
    args = parser.parse_args()
    with (ROOT / "Cargo.toml").open("rb") as handle:
        validate_version(args.version, tomllib.load(handle))
    if args.check_ref:
        validate_ref(args.version, os.environ)
    if args.check_registry:
        validate_registry(args.version)
    if args.check_environment:
        token = os.environ.get("GH_TOKEN")
        if not token:
            raise ReleaseError("GitHub token is required to inspect existing prod protection rules")
        validate_environment(fetch_json(f"https://api.github.com/repos/{REPOSITORY}/environments/prod", token=token))
    if args.check_ci:
        validate_ci(
            os.environ.get("GITHUB_SHA", ""),
            os.environ.get("GH_TOKEN"),
        )
    print(f"Release preflight passed for {PACKAGE} {args.version}")


if __name__ == "__main__":
    try:
        main()
    except (ReleaseError, KeyError, ValueError) as error:
        sys.exit(f"Release blocked: {error}")
