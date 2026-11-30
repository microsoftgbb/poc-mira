import importlib.util
import io
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location(
    "prepare_workflow_release",
    Path(__file__).resolve().parents[1] / "prepare_workflow_release.py",
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)
import procedure_release


class WorkflowReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "procedure-releases").mkdir()
        (self.root / "procedure-releases/reviewed.json").write_text("{}")
        (self.root / "outside.json").write_text("{}")

    def test_release_must_remain_inside_reviewed_directory(self):
        for value in (
            "outside.json", "../outside.json", str(self.root / "outside.json"),
            "procedure-releases/../outside.json",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                MODULE.release_path(self.root, value)
        (self.root / "procedure-releases/escape.json").symlink_to(
            self.root / "outside.json"
        )
        with self.assertRaises(ValueError):
            MODULE.release_path(self.root, "procedure-releases/escape.json")

    def test_matching_revision_stages_validated_bytes_without_overwrite(self):
        revision = "a" * 64
        release = SimpleNamespace(revision=revision, raw=b'{"approved":true}\n')
        output = self.root / "staged.json"
        with patch.object(MODULE, "validate_release", return_value=release) as validate:
            receipt = MODULE.stage(
                self.root, "procedure-releases/reviewed.json", revision,
                "source", "organization", output,
            )
            validate.assert_called_once_with(b"{}", "source", "organization")
            self.assertTrue(receipt["validated"])
            self.assertEqual(output.read_bytes(), release.raw)
            with self.assertRaises(FileExistsError):
                MODULE.stage(
                    self.root, "procedure-releases/reviewed.json", revision,
                    "source", "organization", output,
                )

    def test_digest_mismatch_never_writes_staged_release(self):
        output = self.root / "staged.json"
        release = SimpleNamespace(revision="a" * 64, raw=b"{}")
        with patch.object(MODULE, "validate_release", return_value=release):
            with self.assertRaises(ValueError):
                MODULE.stage(
                    self.root, "procedure-releases/reviewed.json", "b" * 64,
                    "source", "organization", output,
                )
        self.assertFalse(output.exists())

    def test_real_operator_envelope_is_staged_and_namespace_mismatch_denied(self):
        fixtures = Path(procedure_release.__file__).parent / "tests/fixtures"
        corpus = json.loads((fixtures / "corpus.json").read_bytes())
        curation = json.loads((fixtures / "curation.json").read_bytes())
        now = datetime.now(timezone.utc)
        release = procedure_release.build_release(
            corpus, curation, source_commit="a" * 40,
            source_checked_at=(now - timedelta(hours=2)).isoformat(),
            owner="synthetic-reviewer", review_reference="synthetic-review",
            reviewed_at=(now - timedelta(hours=1)).isoformat(),
            effective_at=(now - timedelta(minutes=30)).isoformat(),
            valid_until=(now + timedelta(hours=2)).isoformat(), now=now,
        )
        (self.root / "procedure-releases/reviewed.json").write_bytes(release.raw)
        output = self.root / "staged.json"
        source = corpus["source_namespace"]
        organization = corpus["organization_namespace"]
        MODULE.stage(self.root, "procedure-releases/reviewed.json",
                     release.revision, source, organization, output)
        self.assertEqual(output.read_bytes(), release.raw)
        rejected = self.root / "rejected.json"
        with self.assertRaises(ValueError):
            MODULE.stage(self.root, "procedure-releases/reviewed.json",
                         release.revision, source, "another-synthetic-scope", rejected)
        self.assertFalse(rejected.exists())

    def test_invalid_envelope_is_a_clean_cli_failure(self):
        output = self.root / "staged.json"
        arguments = [
            "prepare_workflow_release.py",
            "--release", "procedure-releases/reviewed.json",
            "--revision", "a" * 64,
            "--source", "source",
            "--organization", "organization",
            "--output", str(output),
        ]
        error = io.StringIO()
        with (
            patch.object(MODULE, "ROOT", self.root),
            patch.object(MODULE.sys, "argv", arguments),
            patch.object(MODULE.sys, "stderr", error),
            self.assertRaises(SystemExit) as result,
        ):
            MODULE.main()
        self.assertEqual(result.exception.code, 1)
        self.assertIn("Release staging failed:", error.getvalue())
        self.assertNotIn("Traceback", error.getvalue())
        self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
