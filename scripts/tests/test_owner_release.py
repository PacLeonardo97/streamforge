"""Regression coverage for owner-approved releases."""

import unittest
from test_release import release


class OwnerReleaseApproval(unittest.TestCase):
    def test_owner_can_approve_release(self):
        release.validate_environment({
            "name": "prod",
            "protection_rules": [{
                "type": "required_reviewers",
                "reviewers": [1],
                "prevent_self_review": False,
            }],
        })

    def test_missing_reviewers_are_rejected(self):
        with self.assertRaises(release.ReleaseError):
            release.validate_environment({
                "name": "prod",
                "protection_rules": [{
                    "type": "required_reviewers",
                    "reviewers": [],
                    "prevent_self_review": False,
                }],
            })


if __name__ == "__main__":
    unittest.main()
