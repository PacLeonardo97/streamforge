"""Release policy tests use disposable local Git refs; no remote mutations."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("release", Path(__file__).parents[1] / "check-release.py")
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class ReleasePolicy(unittest.TestCase):
    def manifest(self):
        return {"package": {"name": "streamforge-rs", "version": "0.1.0", "license": "MIT",
                            "repository": "https://github.com/PacLeonardo97/streamforge"}}

    def test_version_matches_metadata(self):
        release.validate_version("0.1.0", self.manifest())
        for invalid in ["v0.1.0", "0.1.1", "00.1.0", "0.1.0;echo token", "0.1.0-rc.1"]:
            with self.assertRaises(release.ReleaseError):
                release.validate_version(invalid, self.manifest())

    def test_workspace_and_unlicensed_packages_rejected(self):
        manifest = self.manifest() | {"workspace": {}}
        with self.assertRaises(release.ReleaseError):
            release.validate_version("0.1.0", manifest)
        manifest = self.manifest()
        manifest["package"]["license"] = "UNLICENSED"
        with self.assertRaises(release.ReleaseError):
            release.validate_version("0.1.0", manifest)

    def test_registry_missing_and_duplicate(self):
        release.validate_registry("0.1.0", lambda *a, **k: None)
        with self.assertRaisesRegex(release.ReleaseError, "already exists"):
            release.validate_registry("0.1.0", lambda *a, **k: {"versions": [{"num": "0.1.0", "yanked": True}]})
        release.validate_registry("0.1.1", lambda *a, **k: {"versions": [{"num": "0.1.0"}], "crate": self.manifest()["package"]})
        with self.assertRaises(release.ReleaseError):
            release.validate_registry("0.1.1", lambda *a, **k: {"versions": [], "crate": {"repository": "https://example.com"}})

    def test_registry_unavailable_is_not_treated_as_available(self):
        def unavailable(*args, **kwargs):
            raise release.ReleaseError("service unavailable")
        with self.assertRaises(release.ReleaseError):
            release.validate_registry("0.1.0", unavailable)

    def test_review_rules_fail_closed(self):
        for environment in [{}, {"name": "prod"}, {"name": "prod", "protection_rules": [{"type": "required_reviewers", "reviewers": [1]}]}]:
            with self.assertRaises(release.ReleaseError):
                release.validate_environment(environment)
        release.validate_environment({"name": "prod", "protection_rules": [{"type": "required_reviewers", "reviewers": [1], "prevent_self_review": True}]})

    def test_tag_main_ancestry_and_explicit_confirmation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=root, text=True, stderr=subprocess.DEVNULL).strip()
            git("init", "-b", "main")
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", "test fixture")
            sha = git("rev-parse", "HEAD")
            git("update-ref", "refs/remotes/origin/main", sha)
            git("tag", "v0.1.0")
            environment = {"GITHUB_EVENT_NAME": "workflow_dispatch", "CONFIRM_PUBLISH": "true",
                           "GITHUB_REPOSITORY": release.REPOSITORY, "GITHUB_REF": "refs/tags/v0.1.0", "GITHUB_SHA": sha}
            release.validate_ref("0.1.0", environment, root)
            for change in [{"GITHUB_REF": "refs/heads/main"}, {"CONFIRM_PUBLISH": "false"}, {"GITHUB_SHA": "bad"}, {"GITHUB_EVENT_NAME": "push"}]:
                with self.assertRaises(release.ReleaseError):
                    release.validate_ref("0.1.0", environment | change, root)
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", "outside approved ancestry")
            git("tag", "v0.1.1")
            with self.assertRaises(release.ReleaseError):
                release.validate_ref("0.1.1", environment | {"GITHUB_REF": "refs/tags/v0.1.1", "GITHUB_SHA": git("rev-parse", "HEAD")}, root)


if __name__ == "__main__":
    unittest.main()
