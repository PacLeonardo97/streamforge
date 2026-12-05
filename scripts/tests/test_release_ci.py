"""Regression tests for exact-commit release quality validation."""

import unittest

from test_release import release


class ReleaseCI(unittest.TestCase):
    SHA = "a" * 40

    def valid_run(self):
        return {
            "head_sha": self.SHA,
            "head_branch": "main",
            "event": "push",
            "status": "completed",
            "conclusion": "success",
            "head_repository": {
                "full_name": release.REPOSITORY,
            },
        }

    def test_accepts_successful_exact_commit(self):
        release.validate_workflow_runs(
            {"workflow_runs": [self.valid_run()]},
            self.SHA,
            "ci.yml",
        )

    def test_rejects_missing_runs(self):
        with self.assertRaises(release.ReleaseError):
            release.validate_workflow_runs(
                {"workflow_runs": []},
                self.SHA,
                "ci.yml",
            )

    def test_rejects_invalid_runs(self):
        invalid = [
            {"head_sha": "b" * 40},
            {"head_branch": "feature"},
            {"event": "pull_request"},
            {"event": "workflow_dispatch"},
            {"status": "in_progress"},
            {"conclusion": "failure"},
            {"conclusion": "cancelled"},
            {"conclusion": "skipped"},
            {"conclusion": "neutral"},
            {"head_repository": {"full_name": "other/repo"}},
        ]

        for changes in invalid:
            with self.subTest(changes=changes):
                run = self.valid_run() | changes

                with self.assertRaises(release.ReleaseError):
                    release.validate_workflow_runs(
                        {"workflow_runs": [run]},
                        self.SHA,
                        "ci.yml",
                    )

    def test_rejects_latest_failed_run(self):
        failed = self.valid_run() | {"conclusion": "failure"}

        with self.assertRaises(release.ReleaseError):
            release.validate_workflow_runs(
                {"workflow_runs": [failed, self.valid_run()]},
                self.SHA,
                "ci.yml",
            )

    def test_rejects_invalid_response(self):
        for data in [None, {}, {"workflow_runs": None}]:
            with self.assertRaises(release.ReleaseError):
                release.validate_workflow_runs(
                    data,
                    self.SHA,
                    "ci.yml",
                )


if __name__ == "__main__":
    unittest.main()
