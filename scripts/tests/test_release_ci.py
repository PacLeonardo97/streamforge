"""Regression tests for exact-commit release quality validation."""

import unittest

from test_release import release


class ReleaseCI(unittest.TestCase):
    SHA = "a" * 40

    def valid_run(self):
        return {
            "id": 12345,
            "run_attempt": 1,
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


    def valid_jobs(self, workflow="ci.yml"):
        jobs = [
            {
                "name": name,
                "status": "completed",
                "conclusion": "success",
            }
            for name in sorted(release.REQUIRED_WORKFLOWS[workflow])
        ]

        return {"total_count": len(jobs), "jobs": jobs}

    def test_accepts_all_required_jobs(self):
        for workflow in release.REQUIRED_WORKFLOWS:
            with self.subTest(workflow=workflow):
                release.validate_workflow_jobs(
                    self.valid_jobs(workflow), workflow
                )

    def test_rejects_missing_platform(self):
        data = self.valid_jobs()
        data["jobs"].pop()
        data["total_count"] -= 1

        with self.assertRaises(release.ReleaseError):
            release.validate_workflow_jobs(data, "ci.yml")

    def test_rejects_incomplete_job_response(self):
        data = self.valid_jobs()
        data["total_count"] += 1

        with self.assertRaises(release.ReleaseError):
            release.validate_workflow_jobs(data, "ci.yml")

    def test_rejects_duplicate_jobs(self):
        data = self.valid_jobs()
        data["jobs"].append(data["jobs"][0].copy())
        data["total_count"] += 1

        with self.assertRaises(release.ReleaseError):
            release.validate_workflow_jobs(data, "ci.yml")

    def test_rejects_unsuccessful_jobs(self):
        for conclusion in (
            "failure", "cancelled", "skipped", "neutral", None
        ):
            with self.subTest(conclusion=conclusion):
                data = self.valid_jobs()
                data["jobs"][0]["conclusion"] = conclusion

                with self.assertRaises(release.ReleaseError):
                    release.validate_workflow_jobs(data, "ci.yml")

    def test_rejects_pending_jobs(self):
        data = self.valid_jobs()
        data["jobs"][0]["status"] = "in_progress"

        with self.assertRaises(release.ReleaseError):
            release.validate_workflow_jobs(data, "ci.yml")

    def test_rejects_invalid_run_identity(self):
        for changes in (
            {"id": None},
            {"id": -1},
            {"run_attempt": None},
            {"run_attempt": 0},
        ):
            with self.subTest(changes=changes):
                run = self.valid_run() | changes

                with self.assertRaises(release.ReleaseError):
                    release.validate_workflow_runs(
                        {"workflow_runs": [run]},
                        self.SHA,
                        "ci.yml",
                    )

    def test_validates_exact_workflow_attempt(self):
        requests = []

        def fetch(url, token=None):
            requests.append(url)
            self.assertEqual(token, "test-token")

            for workflow in release.REQUIRED_WORKFLOWS:
                if f"/workflows/{workflow}/runs?" in url:
                    return {"workflow_runs": [self.valid_run()]}

            self.assertIn("/runs/12345/attempts/1/jobs?", url)

            index = len(requests) // 2 - 1
            workflow = list(release.REQUIRED_WORKFLOWS)[index]

            return self.valid_jobs(workflow)

        release.validate_ci(self.SHA, "test-token", fetch=fetch)

        self.assertEqual(len(requests), 6)


if __name__ == "__main__":
    unittest.main()
