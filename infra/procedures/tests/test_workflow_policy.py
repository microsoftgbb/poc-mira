import importlib.util
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location(
    "workflow_policy", Path(__file__).resolve().parents[1] / "workflow_policy.py"
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class PublicationAuthorizationTests(unittest.TestCase):
    def context(self):
        return {
            "GITHUB_EVENT_NAME": "workflow_dispatch",
            "PROCEDURE_PUBLISHING_ENABLED": "true", "CONFIRM_PUBLICATION": "true",
            "GITHUB_REF_PROTECTED": "true", "DEFAULT_BRANCH": "main",
            "GITHUB_REF": "refs/heads/main",
            "AZURE_CLIENT_ID": "11111111-1111-4111-8111-111111111111",
            "AZURE_TENANT_ID": "22222222-2222-4222-8222-222222222222",
            "SOURCE": "example/procedures", "ORGANIZATION": "example",
            "PROCEDURE_REDIS_HOST": "redis.example.invalid",
            "EXPECTED_GENERATION": "0", "RELEASE_REVISION": "a" * 64,
        }

    def test_exact_manual_protected_context_is_authorized(self):
        MODULE.authorize(self.context())

    def test_missing_configuration_always_denies(self):
        for key in self.context():
            env = self.context()
            del env[key]
            with self.subTest(key=key), self.assertRaises(ValueError):
                MODULE.authorize(env)

    def test_pr_unprotected_other_branch_and_malformed_inputs_deny(self):
        for key, value in (
            ("GITHUB_EVENT_NAME", "pull_request"),
            ("GITHUB_REF_PROTECTED", "false"), ("GITHUB_REF", "refs/heads/feature"),
            ("PROCEDURE_PUBLISHING_ENABLED", "TRUE"), ("CONFIRM_PUBLICATION", "false"),
            ("AZURE_CLIENT_ID", "00000000-0000-0000-0000-000000000000"),
            ("PROCEDURE_REDIS_HOST", "https://redis.example.invalid"),
            ("EXPECTED_GENERATION", "-1"), ("EXPECTED_GENERATION", "1; command"),
            ("RELEASE_REVISION", "not-a-revision"),
        ):
            env = self.context()
            env[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                MODULE.authorize(env)

    def test_missing_operator_contribution_denies_publication(self):
        with self.assertRaisesRegex(ValueError, "operator procedure-distribution"):
            MODULE.require_operator(Path(__file__).parent)


if __name__ == "__main__":
    unittest.main()
