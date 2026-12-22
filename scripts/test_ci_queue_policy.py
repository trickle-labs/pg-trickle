"""Safety controls for deferring CI work to the enforced merge queue."""

import copy
import io
import json
import unittest
from unittest.mock import patch

import ci_queue_policy as policy


class QueuePolicyTests(unittest.TestCase):
    def ruleset(self):
        return {
            "id": policy.RULESET_ID,
            "source": policy.REPOSITORY,
            "source_type": "Repository",
            "target": "branch",
            "enforcement": "active",
            "conditions": {"ref_name": {"include": ["~DEFAULT_BRANCH"], "exclude": []}},
            "bypass_actors": [],
            "rules": [
                *({"type": kind} for kind in (
                    "pull_request", "required_linear_history", "non_fast_forward", "deletion"
                )),
                {"type": "merge_queue", "parameters": {
                    "merge_method": "SQUASH", "grouping_strategy": "ALLGREEN",
                }},
                {"type": "required_status_checks", "parameters": {
                    "required_status_checks": [
                        {"context": name, "integration_id": policy.ACTIONS_APP_ID}
                        for name in policy.REQUIRED_CHECKS
                    ]
                }},
            ],
        }

    def env(self):
        return {
            "GITHUB_EVENT_NAME": "pull_request",
            "GITHUB_REPOSITORY": policy.REPOSITORY,
            "GITHUB_BASE_REF": "main",
            "QUEUE_POLICY_CHANGED": "false",
            "PR_CHANGED_FILES": "2",
        }

    def test_enforced_queue_with_actions_checks_allows_deferral(self):
        valid = self.ruleset()
        self.assertTrue(policy.can_defer(valid))
        for strict in (True, False):
            valid["rules"][-1]["parameters"]["strict_required_status_checks_policy"] = strict
            self.assertTrue(policy.can_defer(valid))

    def test_missing_wrong_or_inactive_rules_cannot_defer(self):
        valid = self.ruleset()
        for key, bad in (
            ("id", 1), ("source", "another/repo"), ("target", "tag"),
            ("source_type", "Organization"), ("enforcement", "evaluate"),
            ("conditions", {"ref_name": {"include": ["refs/heads/other"], "exclude": []}}),
            ("bypass_actors", [{"actor_id": 1}]), ("rules", None),
        ):
            with self.subTest(key=key):
                self.assertFalse(policy.can_defer({**valid, key: bad}))
        for kind in ("merge_queue", "required_status_checks", "required_linear_history"):
            missing = {**valid, "rules": [r for r in valid["rules"] if r["type"] != kind]}
            self.assertFalse(policy.can_defer(missing))
        for bad in (None, [], "invalid", {}):
            self.assertFalse(policy.can_defer(bad))

    def test_queue_strategy_and_required_check_source_cannot_be_weakened(self):
        valid = self.ruleset()
        for key, bad in (("merge_method", "MERGE"), ("grouping_strategy", "HEADGREEN")):
            modified = copy.deepcopy(valid)
            modified["rules"][-2]["parameters"][key] = bad
            self.assertFalse(policy.can_defer(modified))
        for key, bad in (("context", "nonrequired"), ("integration_id", 123)):
            modified = copy.deepcopy(valid)
            modified["rules"][-1]["parameters"]["required_status_checks"][0][key] = bad
            self.assertFalse(policy.can_defer(modified))

    def test_policy_changes_incomplete_diffs_and_non_pr_events_never_defer(self):
        for key, bad in (
            ("GITHUB_EVENT_NAME", "merge_group"), ("GITHUB_EVENT_NAME", "push"),
            ("GITHUB_EVENT_NAME", "schedule"), ("GITHUB_EVENT_NAME", "workflow_dispatch"),
            ("GITHUB_REPOSITORY", "fork/repo"), ("GITHUB_BASE_REF", "other"),
            ("QUEUE_POLICY_CHANGED", "true"), ("QUEUE_POLICY_CHANGED", ""),
            ("PR_CHANGED_FILES", "0"), ("PR_CHANGED_FILES", "2501"),
            ("PR_CHANGED_FILES", "invalid"),
        ):
            with self.subTest(key=key, bad=bad):
                with patch("urllib.request.urlopen") as fetch:
                    self.assertFalse(policy.should_defer({**self.env(), key: bad}))
                    fetch.assert_not_called()

    def test_api_success_and_outage_falls_back_to_full_pr(self):
        with patch("urllib.request.urlopen", return_value=io.StringIO(json.dumps(self.ruleset()))) as fetch:
            self.assertTrue(policy.should_defer(self.env()))
            self.assertEqual(fetch.call_args.kwargs["timeout"], 10)
        with patch("urllib.request.urlopen", side_effect=TimeoutError):
            self.assertFalse(policy.should_defer(self.env()))
        with patch("urllib.request.urlopen", return_value=io.StringIO("not json")):
            self.assertFalse(policy.should_defer(self.env()))


if __name__ == "__main__":
    unittest.main()
