import asyncio
import importlib.util
import io
import json
import os
import queue
import shutil
import socket
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from procedure_corpus import CorpusInvalid, canonical, digest, read_json_bytes, revision
from procedure_distribution import DistributedRetriever
from procedure_http import ProcedureMiddleware, install_procedure_retrieval
from procedure_publisher import Publisher
from procedure_publisher_auth import (
    MAX_ASSERTION_RESPONSE_BYTES, create_github_provider, github_assertion_callback,
)
from procedure_redis import (
    RedisConfig, RedisStore, StoreUnavailable, _create_cluster_client,
    _tls_seed_address_remap, close_client, create_client,
)
from procedure_release import (
    MAX_CONTROL_BYTES, MAX_RELEASE_BYTES, Control, Keys, bounded_object, build_release,
    timestamp, validate_control, validate_release,
)
from procedure_retrieval import ProcedureConfig

SOURCE = "synthetic-tests/procedures"
ORG = "synthetic-training-organization"
NOW = datetime(2026, 9, 11, 18, tzinfo=timezone.utc)
KEYS = Keys(SOURCE, ORG)
CONFIG = ProcedureConfig(
    ROOT / "tests/fixtures/curation.json", ROOT / "tests/fixtures/corpus.json", SOURCE, ORG,
    source_mode="redis",
)
QUESTION = "What is the difference between APPROVED and READY?"


def release(*, marker="", now=NOW):
    curation = json.loads(CONFIG.curation_path.read_bytes())
    corpus = json.loads(CONFIG.corpus_path.read_bytes())
    if marker:
        # Change content, curation and corpus hashes together like a real export.
        curation["organization_name"] += marker
        corpus["organization_name"] += marker
        corpus["curation_revision"] = revision(curation)
        document = corpus["documents"][0]
        document["content"] += "\n" + marker + "\n"
        document["content_revision"] = digest(document["content"].encode())
        corpus["corpus_revision"] = revision({
            k: v for k, v in corpus.items() if k != "corpus_revision"
        })
    return build_release(
        corpus, curation, source_commit="a" * 40,
        source_checked_at=(now - timedelta(hours=2)).isoformat(),
        owner="procedure-owners", review_reference="review-123",
        reviewed_at=(now - timedelta(hours=1)).isoformat(),
        effective_at=(now - timedelta(minutes=30)).isoformat(),
        valid_until=(now + timedelta(hours=2)).isoformat(), now=now,
    )


class FakeStore:
    def __init__(self, value):
        self.value = value
        self.current = Control(1, value.revision, "active")
        self.failure = None
        self.controls = []
        self.reads = 0
        self.notices = queue.Queue()
        self.closed = False
        self.subscriptions = 0
        self.checked = threading.Event()

    def control(self):
        self.reads += 1
        self.checked.set()
        if self.failure:
            raise self.failure
        if self.controls:
            item = self.controls.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return self.current

    def release(self, _):
        self.reads += 1
        return self.value.raw

    def update(self, value):
        self.value = value
        self.current = Control(self.current.generation + 1, value.revision, "active")

    def subscribe(self):
        self.subscriptions += 1

    def notice(self, timeout):
        try:
            item = self.notices.get(timeout=timeout)
            if isinstance(item, Exception):
                raise item
            return item
        except queue.Empty:
            return None

    def reset_subscription(self):
        pass

    def close(self):
        self.closed = True


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.release = release()

    def test_deterministic_revision_and_typed_namespace_keys(self):
        self.assertEqual(self.release.raw, release().raw)
        self.assertEqual(self.release.revision, release().revision)
        keys = [KEYS.active, KEYS.revoked, KEYS.release(self.release.revision), KEYS.channel]
        self.assertEqual(len({key.split("{")[1].split("}")[0] for key in keys}), 1)
        self.assertNotEqual(KEYS.prefix, Keys(SOURCE, "another-org").prefix)
        self.assertNotEqual(KEYS.prefix, Keys("another-source", ORG).prefix)
        self.assertNotIn(SOURCE, KEYS.prefix)

    def test_tamper_mismatched_assets_unknown_fields_and_missing_approval(self):
        mutations = [
            lambda v: v.update(corpus_hash="0" * 64),
            lambda v: v["corpus"].update(curation_revision="0" * 64),
            lambda v: v["corpus"].update(notice="Approved live switching instructions"),
            lambda v: v.update(extra=True),
            lambda v: v.update(format_version=True),
            lambda v: v.update(source_commit="not-a-commit"),
            lambda v: v.update(source_namespace="other"),
            lambda v: v["curation"].update(organization_namespace="other"),
            lambda v: v["approval"].update(status="pending"),
            lambda v: v["approval"].update(owner=""),
            lambda v: v.update(valid_until=(NOW - timedelta(seconds=1)).isoformat()),
            lambda v: v.update(effective_at=(NOW + timedelta(seconds=1)).isoformat()),
            lambda v: v["approval"].update(reviewed_at=(NOW + timedelta(seconds=1)).isoformat()),
            lambda v: v.update(source_checked_at="2026-09-11T08:00:00"),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                value = read_json_bytes(self.release.raw)
                mutate(value)
                value["release_revision"] = revision({
                    k: v for k, v in value.items() if k != "release_revision"
                })
                with self.assertRaises(CorpusInvalid):
                    validate_release(canonical(value), SOURCE, ORG, now=NOW)

    def test_deadline_checked_per_validation_and_sha256_git_commit_supported(self):
        with self.assertRaises(CorpusInvalid):
            validate_release(self.release.raw, SOURCE, ORG, now=self.release.valid_until)
        value = read_json_bytes(self.release.raw)
        value["source_commit"] = "b" * 64
        value["release_revision"] = revision({
            k: v for k, v in value.items() if k != "release_revision"
        })
        self.assertEqual(
            validate_release(canonical(value), SOURCE, ORG, now=NOW).source_commit, "b" * 64,
        )
        for text in ("2026-09-11T01:00:00-07:00", "2026-99-99T00:00:00Z", "not a date"):
            with self.assertRaises(CorpusInvalid):
                timestamp(text)

    def test_bounded_bytes_depth_duplicates_and_nonstandard_numbers(self):
        for raw in (
            b" " * (MAX_RELEASE_BYTES + 1),
            b'{"x":1,"x":2}', b'{"x":NaN}', b'{"x":' + b"[" * 20 + b"0" + b"]" * 20 + b"}",
        ):
            with self.assertRaises(CorpusInvalid):
                bounded_object(raw, MAX_RELEASE_BYTES)

    def test_malformed_controls(self):
        good = {"format_version": 1, "generation": 1, "revision": "a" * 64, "status": "active"}
        self.assertEqual(validate_control(canonical(good)).generation, 1)
        for key, value in (
            ("generation", True), ("generation", 0), ("generation", -1),
            ("generation", 2**53), ("generation", 1.5),
            ("revision", "../../scope"), ("status", "unknown"),
            ("format_version", True), ("extra", 1),
        ):
            with self.subTest(key=key, value=value), self.assertRaises(CorpusInvalid):
                validate_control(canonical({**good, key: value}))
        with self.assertRaises(CorpusInvalid):
            validate_control(b" " * (MAX_CONTROL_BYTES + 1))

    def test_offline_cli_validation_and_dry_run_need_no_cloud_imports(self):
        scratch = ROOT / "tests" / (".scratch-release-" + uuid4().hex)
        scratch.mkdir()
        self.addCleanup(shutil.rmtree, scratch)
        path = scratch / "release.json"
        path.write_bytes(release(now=datetime.now(timezone.utc)).raw)
        base = [
            sys.executable, str(ROOT / "tools/procedure_release.py"), "--source", SOURCE,
            "--organization", ORG,
        ]
        for command in (
            ["validate", "--release", str(path)],
            ["publish", "--release", str(path), "--expected-generation", "0", "--dry-run"],
            ["publish", "--release", str(path), "--expected-generation", "0",
             "--dry-run", "--github-oidc"],
        ):
            result = subprocess.run(base + command, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(json.loads(result.stdout)["committed"])
        path.write_bytes(b"{}")
        result = subprocess.run(
            base + ["validate", "--release", str(path)], capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("Traceback", result.stderr)


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.value = release()
        self.store = FakeStore(self.value)
        self.monotonic = 0.0
        self.now = NOW
        self.runtime = DistributedRetriever(
            CONFIG, RedisConfig("127.0.0.1", local_test=True),
            clock=lambda: self.monotonic, wall_clock=lambda: self.now,
        )
        self.alias = self.value.curation["topics"][0]["questions"][0]

    def hydrate(self):
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.status()["status"], "healthy")

    def assert_unavailable_endpoints(self):
        async def invoke(path):
            messages = []
            payload = {"input": self.alias}
            if path == "/procedures/responses":
                payload["retrieval_source"] = "curated_procedures"
            async def app(*args):
                self.fail("Unavailable procedure request entered general routing")
            async def receive():
                return {"type": "http.request", "body": json.dumps(payload).encode()}
            async def send(message):
                messages.append(message)
            await ProcedureMiddleware(app, retriever=self.runtime)(
                {"type": "http", "method": "POST", "path": path,
                 "headers": [(b"content-type", b"application/json")]}, receive, send,
            )
            self.assertEqual(messages[0]["status"], 503)
            self.assertEqual(json.loads(messages[1]["body"])["retrieval"]["evidence"], [])
        for path in ("/responses", "/procedures/responses"):
            asyncio.run(invoke(path))

    def assert_known_invalid_beats_later_timeout(self, status, memberships):
        self.hydrate()
        self.runtime.query_response(self.alias)
        last_success = self.runtime._last_success
        last_success_at = self.runtime._last_success_at
        self.monotonic = 100
        client = Mock()
        client.getrange.side_effect = [
            canonical({"format_version": 1, "generation": 2,
                       "revision": self.value.revision, "status": status}),
            OSError("final control timeout"),
        ]
        client.sismember.side_effect = memberships
        with patch.object(
            RedisStore, "_raise_transport", side_effect=StoreUnavailable("transport timeout"),
        ) as classify:
            self.runtime.reconcile(RedisStore(client, KEYS))
            self.assert_unavailable_endpoints()
            classify.assert_not_called()
        self.assertEqual(client.getrange.call_count, 1)
        self.assertEqual(self.runtime._last_success, last_success)
        self.assertEqual(self.runtime._last_success_at, last_success_at)
        self.assertEqual(self.runtime.status()["last_error"], "invalid_authority")
        self.assertFalse(self.runtime._snapshot.retriever.cache)
        return client

    def test_withdrawn_status_precedes_ledger_timeout(self):
        client = self.assert_known_invalid_beats_later_timeout(
            "withdrawn", [OSError("ledger timeout")],
        )
        client.sismember.assert_not_called()

    def test_missing_ledger_precedes_revocation_timeout(self):
        client = self.assert_known_invalid_beats_later_timeout(
            "active", [False, OSError("revocation lookup timeout")],
        )
        self.assertEqual(client.sismember.call_count, 1)

    def test_positive_revocation_precedes_final_control_timeout(self):
        client = self.assert_known_invalid_beats_later_timeout("active", [True, True])
        self.assertEqual(client.sismember.call_count, 2)

    def rejected_observation(self, control, memberships, *, final=None):
        client = Mock()
        wire = lambda c: canonical({
            "format_version": 1, "generation": c.generation,
            "revision": c.revision, "status": c.status,
        })
        client.getrange.side_effect = [
            wire(control), wire(final) if final else OSError("late control timeout"),
        ]
        client.sismember.side_effect = memberships
        with patch.object(
            RedisStore, "_raise_transport", side_effect=StoreUnavailable("transport timeout"),
        ):
            self.runtime.reconcile(RedisStore(client, KEYS))
        return client

    def assert_control_observation_survives_rejection(self, kind):
        self.hydrate()
        last_success = self.runtime._last_success
        last_success_at = self.runtime._last_success_at
        self.monotonic = 100
        replacement = release(marker=" observed rejected release")
        control = Control(
            2, replacement.revision, "withdrawn" if kind == "withdrawn" else "active",
        )
        memberships = {
            "withdrawn": [OSError("ledger timeout")],
            "revoked": [True, True],
            "missing-ledger": [False, OSError("revocation timeout")],
        }[kind]
        self.rejected_observation(control, memberships)
        self.assert_unavailable_endpoints()
        self.assertEqual(self.runtime.status()["observed_generation"], 2)
        self.assertEqual(self.runtime.status()["observed_control_status"], control.status)
        self.assertEqual(self.runtime.status()["generation"], 1)
        # Neither restoring generation 1 nor reusing generation 2 with another
        # revision/status can undo a schema-valid generation-2 observation.
        for generation in (1, 2):
            self.store.current = Control(generation, self.value.revision, "active")
            self.runtime.reconcile(self.store)
            self.assert_unavailable_endpoints()
            self.assertEqual(self.runtime._last_success, last_success)
            self.assertEqual(self.runtime._last_success_at, last_success_at)
        safe = release(marker=" newly reviewed higher generation")
        self.store.value = safe
        self.store.current = Control(3, safe.revision, "active")
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)

    def test_withdrawn_control_observation_blocks_regression_and_generation_reuse(self):
        self.assert_control_observation_survives_rejection("withdrawn")

    def test_revoked_control_observation_blocks_regression_and_generation_reuse(self):
        self.assert_control_observation_survives_rejection("revoked")

    def test_missing_ledger_control_observation_blocks_regression_and_generation_reuse(self):
        self.assert_control_observation_survives_rejection("missing-ledger")

    def test_control_timeout_carries_newer_observation_without_renewing_lease(self):
        self.hydrate()
        last_success = self.runtime._last_success
        self.monotonic = 100
        replacement = release(marker=" newer pointer before connection failure")
        self.rejected_observation(
            Control(2, replacement.revision, "active"), [OSError("initial ledger timeout")],
        )
        self.assertEqual(self.runtime.status()["status"], "stale")
        self.assertEqual(self.runtime.status()["observed_generation"], 2)
        self.assertEqual(self.runtime._last_success, last_success)
        self.runtime.reconcile(self.store)  # generation 1 is not a recovery path
        self.assert_unavailable_endpoints()
        self.assertEqual(self.runtime._last_success, last_success)

    def test_changed_final_store_read_retains_all_validated_observations(self):
        self.hydrate()
        last_success = self.runtime._last_success
        self.monotonic = 100
        second = release(marker=" second generation")
        third = release(marker=" third generation")
        self.rejected_observation(
            Control(2, second.revision, "active"), [True, False],
            final=Control(3, third.revision, "active"),
        )
        self.assert_unavailable_endpoints()
        self.assertEqual(self.runtime.status()["observed_generation"], 3)
        self.store.value = second
        self.store.current = Control(2, second.revision, "active")
        self.runtime.reconcile(self.store)
        self.assert_unavailable_endpoints()
        self.assertEqual(self.runtime._last_success, last_success)
        self.store.value = third
        self.store.current = Control(3, third.revision, "active")
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)

    def test_contradictory_observed_generation_stays_rejected_until_higher_generation(self):
        self.hydrate()
        second = release(marker=" activated second generation")
        self.store.update(second)
        self.runtime.reconcile(self.store)
        last_success = self.runtime._last_success
        self.monotonic = 100
        self.rejected_observation(
            Control(2, second.revision, "withdrawn"), [OSError("must not read ledger")],
        )
        self.assert_unavailable_endpoints()
        self.assertEqual(self.runtime.status()["conflicted_generation"], 2)
        self.runtime.reconcile(self.store)  # restore the formerly accepted gen-2 control
        self.assert_unavailable_endpoints()
        self.assertEqual(self.runtime._last_success, last_success)
        third = release(marker=" third generation after contradiction")
        self.store.update(third)
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)
        self.assertIsNone(self.runtime.status()["conflicted_generation"])

    def test_cold_outage_alias_and_dedicated_fail_closed_without_disk_corpus(self):
        self.store.failure = StoreUnavailable()
        self.runtime.reconcile(self.store)
        self.assertIsNotNone(self.runtime.topic_for(self.alias))
        self.assertEqual(self.runtime.response(self.runtime.topic_for(self.alias))[0], 503)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)

    def test_warm_outage_bounded_stale_then_unavailable(self):
        self.hydrate()
        self.store.failure = StoreUnavailable()
        self.monotonic = 299
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.status()["status"], "stale")
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)
        self.monotonic = 300
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)
        self.assertEqual(self.runtime.status()["status"], "unavailable")

    def test_success_same_revision_renews_lease_not_content_validity(self):
        self.hydrate()
        initial = self.runtime._snapshot
        self.monotonic = 290
        self.runtime.reconcile(self.store)
        self.assertIs(self.runtime._snapshot, initial)
        self.monotonic = 580
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)
        self.now = self.value.valid_until
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.status()["last_error"], "invalid_authority")

    def test_invalid_authority_immediately_disables_and_clears_evidence(self):
        for error in ("withdrawn", "missing-active", "missing-ledger", "bad-hash"):
            with self.subTest(error=error):
                self.store.failure = None
                self.hydrate()
                self.runtime.query_response(self.alias)
                self.assertTrue(self.runtime._snapshot.retriever.cache)
                self.store.failure = CorpusInvalid(error)
                self.runtime.reconcile(self.store)
                self.assertEqual(self.runtime.query_response(self.alias)[0], 503)
                self.assertFalse(self.runtime._snapshot.retriever.cache)
                self.assertIsNotNone(self.runtime.topic_for(self.alias))

    def test_same_revision_tampering_does_not_renew_lease_or_serve_last_good(self):
        self.hydrate()
        original_success = self.runtime._last_success
        self.monotonic = 200
        self.store.value = replace(self.value, raw=self.value.raw.replace(
            b'"status": "approved"', b'"status": "revoked"',
        ))
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime._last_success, original_success)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)

    def test_queries_do_not_read_network_or_disk(self):
        self.hydrate()
        before = self.store.reads
        with patch("procedure_retrieval.read_asset", side_effect=AssertionError("disk read")):
            for _ in range(3):
                code, body = self.runtime.query_response(self.alias)
                self.assertEqual(code, 200)
                self.assertEqual(body["retrieval"]["backend"], "redis")
        self.assertEqual(self.store.reads, before)

    def test_revision_swap_invalidates_lru_and_evidence_metadata_stay_together(self):
        self.hydrate()
        self.runtime.query_response(self.alias)
        old = self.runtime._snapshot
        new = release(marker=" revision two")
        self.store.update(new)
        self.runtime.reconcile(self.store)
        self.assertIsNot(old, self.runtime._snapshot)
        self.assertFalse(self.runtime._snapshot.retriever.cache)
        result = self.runtime.query_response(self.alias)[1]["retrieval"]
        self.assertEqual(result["release_revision"], new.revision)
        self.assertEqual(result["curation_revision"], revision(new.curation))
        self.assertTrue(all(
            e["corpus_revision"] == new.corpus["corpus_revision"] for e in result["evidence"]
        ))

    def test_control_change_during_build_never_activates_withdrawn_release(self):
        self.hydrate()
        old = self.runtime._snapshot
        new = release(marker=" replacement")
        self.store.update(new)
        self.store.controls = [self.store.current, CorpusInvalid("withdrawn during build")]
        self.runtime.reconcile(self.store)
        self.assertIs(self.runtime._snapshot, old)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)

    def test_generation_regression_and_reuse_rejected_but_deliberate_rollback_allowed(self):
        self.hydrate()
        new = release(marker=" replacement")
        self.store.update(new)
        self.runtime.reconcile(self.store)
        self.store.current = Control(1, self.value.revision, "active")
        self.store.value = self.value
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)
        self.store.current = Control(2, self.value.revision, "active")
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)
        self.store.current = Control(3, self.value.revision, "active")
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)

    def assert_failed_hydration_remembers_generation(self, failure):
        self.hydrate()
        last_success = self.runtime._last_success
        last_success_at = self.runtime._last_success_at
        new = release(marker=" observed generation two")
        self.store.update(new)
        self.monotonic = 100
        if isinstance(failure, Exception):
            self.store.release = Mock(side_effect=failure)
        else:
            self.store.release = Mock(return_value=failure)
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime._last_success, last_success)
        self.assertEqual(self.runtime._last_success_at, last_success_at)
        self.assertEqual(self.runtime._control.generation, 1)  # last activation, not observation
        self.store.release = Mock(return_value=self.value.raw)
        for generation in (1, 2):
            self.store.current = Control(generation, self.value.revision, "active")
            self.runtime.reconcile(self.store)
            self.assert_unavailable_endpoints()
            self.store.release.assert_not_called()
            self.assertEqual(self.runtime._last_success, last_success)
            self.assertEqual(self.runtime._last_success_at, last_success_at)
        # A deliberate higher-generation rollback remains supported.
        self.store.current = Control(3, self.value.revision, "active")
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 200)

    def test_corrupt_higher_generation_release_prevents_pointer_regression(self):
        self.assert_failed_hydration_remembers_generation(b"{}")

    def test_missing_higher_generation_release_prevents_pointer_regression(self):
        self.assert_failed_hydration_remembers_generation(CorpusInvalid("missing release"))

    def test_unreachable_higher_generation_release_prevents_pointer_regression(self):
        self.assert_failed_hydration_remembers_generation(StoreUnavailable("release timeout"))

    def test_final_control_observation_is_retained_when_activation_is_rejected(self):
        self.hydrate()
        last_success = self.runtime._last_success
        self.monotonic = 100
        newer = Control(2, release(marker=" final control changed").revision, "active")
        self.store.controls = [self.store.current, newer]
        self.runtime.reconcile(self.store)
        self.assert_unavailable_endpoints()
        self.store.release = Mock(return_value=self.value.raw)
        self.runtime.reconcile(self.store)
        self.assert_unavailable_endpoints()
        self.store.release.assert_not_called()
        self.assertEqual(self.runtime._last_success, last_success)

    def test_atomic_queries_concurrent_with_activation(self):
        self.hydrate()
        other = release(marker=" next")
        valid = {
            r.revision: (revision(r.curation), r.corpus["corpus_revision"])
            for r in (self.value, other)
        }
        def query(_):
            for _ in range(12):
                status, response = self.runtime.query_response(self.alias)
                self.assertEqual(status, 200)
                info = response["retrieval"]
                curation, corpus = valid[info["release_revision"]]
                self.assertEqual(info["curation_revision"], curation)
                self.assertTrue(all(e["corpus_revision"] == corpus for e in info["evidence"]))
        def activate(_):
            for value in (other, self.value) * 4:
                self.store.update(value)
                self.runtime.reconcile(self.store)
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = [pool.submit(query, i) for i in range(4)] + [pool.submit(activate, 0)]
            for future in futures:
                future.result()

    def test_retired_alias_stays_owned_not_general_model_fallback(self):
        self.hydrate()
        self.runtime._aliases.add(normalize_retired := "retired reviewed alias")
        self.assertEqual(self.runtime.topic_for(normalize_retired), normalize_retired)
        self.assertEqual(self.runtime.response(normalize_retired)[1]["retrieval"]["status"], "no_match")
        self.store.failure = CorpusInvalid("withdrawn")
        self.runtime.reconcile(self.store)
        self.assertEqual(self.runtime.response(normalize_retired)[0], 503)

    def test_new_release_alias_does_not_expand_automatic_ownership(self):
        original = self.value.curation["topics"][0]["questions"][0]
        raw = read_json_bytes(self.value.raw)
        new_alias = "A newly reviewed alternate planning question?"
        raw["curation"]["topics"][0]["questions"] = [new_alias]
        raw["corpus"]["curation_revision"] = revision(raw["curation"])
        raw["corpus"]["corpus_revision"] = revision({
            k: v for k, v in raw["corpus"].items() if k != "corpus_revision"
        })
        raw["curation_hash"] = revision(raw["curation"])
        raw["corpus_hash"] = revision(raw["corpus"])
        raw["release_revision"] = revision({k: v for k, v in raw.items() if k != "release_revision"})
        changed = validate_release(canonical(raw), SOURCE, ORG, now=NOW)
        self.store.update(changed)
        self.hydrate()
        self.assertIsNone(self.runtime.topic_for(new_alias))
        self.assertIsNotNone(self.runtime.topic_for(original))
        self.assertEqual(
            self.runtime.response(self.runtime.topic_for(original))[1]["retrieval"]["status"],
            "no_match",
        )

    def test_release_namespace_and_pin_are_checked_before_activation(self):
        self.runtime = DistributedRetriever(
            replace(CONFIG, expected_corpus_revision="0" * 64),
            RedisConfig("127.0.0.1", local_test=True), wall_clock=lambda: NOW,
        )
        self.runtime.reconcile(self.store)
        self.assertIsNone(self.runtime._snapshot)
        self.assertEqual(self.runtime.query_response(self.alias)[0], 503)


class LifecycleTests(unittest.TestCase):
    def test_worker_missed_hints_poll_reconnect_coalescing_and_orderly_stop(self):
        first = release(now=datetime.now(timezone.utc))
        second = release(marker=" updated", now=datetime.now(timezone.utc))
        store = FakeStore(first)
        runtime = DistributedRetriever(
            CONFIG, RedisConfig("127.0.0.1", local_test=True, poll_seconds=1),
            store_factory=lambda: store, jitter=lambda a, b: 1,
        )
        def wait_for(predicate):
            deadline = time.monotonic() + 5
            while not predicate() and time.monotonic() < deadline:
                time.sleep(.02)
            self.assertTrue(predicate())
        runtime.start()
        self.addCleanup(runtime.stop)
        first_thread = runtime._thread
        runtime.start()
        self.assertIs(runtime._thread, first_thread)
        wait_for(lambda: runtime.status()["status"] == "healthy")
        store.update(second)  # no publication: periodic correctness must suffice
        wait_for(lambda: runtime.status()["active_revision"] == second.revision)
        before = store.reads
        for notice in [first.revision.encode(), b"", second.revision.encode()] * 5:
            store.notices.put(notice)
        time.sleep(.5)
        self.assertLess(store.reads - before, 15)
        self.assertEqual(runtime.status()["active_revision"], second.revision)
        store.notices.put(StoreUnavailable("connection lost"))
        wait_for(lambda: store.subscriptions >= 2)
        runtime.stop()
        self.assertFalse(first_thread.is_alive())
        self.assertTrue(store.closed)
        self.assertEqual(runtime.status()["status"], "unavailable")

    def test_lifespan_chain_starts_only_once_and_does_not_block_generic_startup(self):
        runtime = Mock()
        runtime.status.return_value = {"backend": "redis", "status": "unavailable"}
        events = []
        async def app(scope, receive, send):
            self.assertEqual((await receive())["type"], "lifespan.startup")
            await send({"type": "lifespan.startup.complete"})
            self.assertEqual((await receive())["type"], "lifespan.shutdown")
            await send({"type": "lifespan.shutdown.complete"})
        pending = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])
        async def receive():
            return next(pending)
        async def send(message):
            events.append(message["type"])
        asyncio.run(ProcedureMiddleware(app, retriever=runtime)(
            {"type": "lifespan"}, receive, send,
        ))
        runtime.start.assert_called_once()
        self.assertTrue(runtime.stop.called)
        self.assertEqual(events, ["lifespan.startup.complete", "lifespan.shutdown.complete"])

    def test_status_and_legacy_alias_unavailability_never_enter_general_router(self):
        value = release()
        runtime = DistributedRetriever(CONFIG, RedisConfig("127.0.0.1", local_test=True))
        calls = []
        async def app(*args):
            calls.append(args)
        async def invoke(path, method, payload=None):
            messages = []
            async def receive():
                return {"type": "http.request", "body": json.dumps(payload).encode()}
            async def send(message):
                messages.append(message)
            await ProcedureMiddleware(app, retriever=runtime)(
                {"type": "http", "path": path, "method": method,
                 "headers": [(b"content-type", b"application/json")]}, receive, send,
            )
            return messages
        for path, method, payload in (
            ("/procedures/status", "GET", None),
            ("/responses", "POST", {"input": value.curation["topics"][0]["questions"][0]}),
            ("/procedures/responses", "POST",
             {"input": "any query", "retrieval_source": "curated_procedures"}),
        ):
            messages = asyncio.run(invoke(path, method, payload))
            self.assertEqual(messages[0]["status"], 503)
            self.assertNotIn(b"127.0.0.1", messages[1]["body"])
        self.assertFalse(calls)
        asyncio.run(invoke("/responses", "POST", {"input": "Who is on shift?"}))
        self.assertEqual(len(calls), 1)

    def test_bundled_and_disabled_modes_import_no_cloud_libraries(self):
        with patch.dict(
            sys.modules, {"redis": None, "redis_entraid": None, "azure.identity": None},
        ), patch(
            "procedure_redis.socket.getaddrinfo", side_effect=AssertionError("unexpected DNS"),
        ) as resolve:
            server = Mock()
            install_procedure_retrieval(server, None)
            install_procedure_retrieval(server, replace(CONFIG, source_mode="bundled"))
            self.assertEqual(server.add_middleware.call_count, 2)
            resolve.assert_not_called()


class TransportTests(unittest.TestCase):
    def test_tls_seed_ip_remap_is_lazy_and_preserves_advertised_shard_port(self):
        resolve = Mock(return_value=[
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.18", 0)),
        ])
        remap = _tls_seed_address_remap("seed.redis.example", resolve=resolve)
        resolve.assert_not_called()
        self.assertEqual(remap(("203.0.113.18", 8502)), ("seed.redis.example", 8502))
        resolve.assert_called_once_with("seed.redis.example", None, type=socket.SOCK_STREAM)

    def test_tls_seed_remap_leaves_foreign_ip_untouched(self):
        resolve = Mock(return_value=[
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.18", 0)),
        ])
        remap = _tls_seed_address_remap("seed.redis.example", resolve=resolve)
        self.assertEqual(remap(("198.51.100.7", 8502)), ("198.51.100.7", 8502))

    def test_tls_seed_remap_leaves_hostnames_untouched_without_dns(self):
        resolve = Mock(side_effect=AssertionError("hostname inputs must not resolve seed"))
        remap = _tls_seed_address_remap("seed.redis.example", resolve=resolve)
        for host in ("seed.redis.example", "other.redis.example", "203.0.113.18.example"):
            self.assertEqual(remap((host, 8502)), (host, 8502))
        resolve.assert_not_called()

    def test_tls_seed_remap_refreshes_dns_on_each_topology_callback(self):
        old = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.18", 0))]
        new = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.19", 0))]
        resolve = Mock(side_effect=[old, new, new])
        remap = _tls_seed_address_remap("seed.redis.example", resolve=resolve)
        self.assertEqual(remap(("203.0.113.18", 8502)), ("seed.redis.example", 8502))
        self.assertEqual(remap(("203.0.113.18", 8502)), ("203.0.113.18", 8502))
        self.assertEqual(remap(("203.0.113.19", 8502)), ("seed.redis.example", 8502))
        self.assertEqual(resolve.call_count, 3)

    def test_tls_seed_remap_dns_outage_never_reuses_old_dns_authorization(self):
        resolve = Mock(side_effect=[
            [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.18", 0))],
            socket.gaierror("synthetic DNS failure"), [],
        ])
        remap = _tls_seed_address_remap("seed.redis.example", resolve=resolve)
        self.assertEqual(remap(("203.0.113.18", 8502)), ("seed.redis.example", 8502))
        for _ in range(2):
            with self.assertRaises(StoreUnavailable):
                remap(("203.0.113.18", 8502))

    def test_tls_seed_remap_matches_multiple_a_aaaa_answers_and_normalized_ipv6(self):
        resolve = Mock(return_value=[
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.18", 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.19", 0)),
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2001:db8::1", 0, 0, 0)),
        ])
        remap = _tls_seed_address_remap("seed.redis.example", resolve=resolve)
        for host in ("203.0.113.18", "203.0.113.19", "2001:0db8:0000::1"):
            self.assertEqual(remap((host, 8502)), ("seed.redis.example", 8502))
        self.assertEqual(remap(("2001:db8::2", 8502)), ("2001:db8::2", 8502))

    def test_local_development_cannot_downgrade_arbitrary_host(self):
        for host in ("localhost", "redis.example.com", "192.0.2.2", "127.0.0.1.example.com"):
            with self.assertRaises(CorpusInvalid):
                RedisConfig(host, local_test=True)
        RedisConfig("127.0.0.1", local_test=True)
        RedisConfig("::1", local_test=True)
        for override in (
            {"host": "redis://user:secret@host"}, {"port": 0}, {"poll_seconds": 0},
            {"max_stale_seconds": float("nan")}, {"socket_timeout": float("inf")},
        ):
            with self.assertRaises(CorpusInvalid):
                RedisConfig(**{"host": "example.redis.azure.net", **override})

    def test_runtime_store_only_uses_bounded_reads_and_subscribe(self):
        value = release()
        control = canonical({
            "format_version": 1, "generation": 1, "revision": value.revision, "status": "active",
        })
        client = Mock()
        client.getrange.side_effect = lambda key, start, end: (
            control if key == KEYS.active else value.raw
        )
        client.sismember.side_effect = lambda key, member: member == "__initialized__"
        store = RedisStore(client, KEYS)
        self.assertEqual(store.control().revision, value.revision)
        self.assertEqual(store.release(value.revision), value.raw)
        store.subscribe()
        client.pubsub.return_value.get_message.return_value = {"data": b'{"active":"forged"}'}
        self.assertEqual(store.notice(.1), b"")
        client.pubsub.return_value.get_message.return_value = {"data": value.revision.encode()}
        self.assertEqual(store.notice(.1), value.revision.encode())
        for name in ("set", "eval", "publish", "delete", "sadd", "expire"):
            getattr(client, name).assert_not_called()
        self.assertTrue(all(
            c.args[1:] in ((0, MAX_CONTROL_BYTES), (0, MAX_RELEASE_BYTES))
            for c in client.getrange.call_args_list
        ))

    def test_missing_revocation_ledger_and_changed_control_are_invalid(self):
        client = Mock()
        raw = canonical({"format_version": 1, "generation": 1, "revision": "a" * 64, "status": "active"})
        client.getrange.return_value = raw
        client.sismember.return_value = False
        store = RedisStore(client, KEYS)
        with self.assertRaises(CorpusInvalid):
            store.control()
        client.sismember.side_effect = [True, False]
        client.getrange.side_effect = [raw, raw.replace(b'"generation": 1', b'"generation": 2')]
        with self.assertRaises(CorpusInvalid):
            store.control()

    def test_invalid_publish_input_never_touches_redis(self):
        client = Mock()
        with self.assertRaises(CorpusInvalid):
            Publisher(client, KEYS).commit("publish", expected_generation=0, raw=b"{}")
        self.assertFalse(client.mock_calls)

    def test_failed_startup_lifespan_stops_worker(self):
        runtime = Mock()
        async def app(scope, receive, send):
            await receive()
            raise RuntimeError("host failed")
        async def receive():
            return {"type": "lifespan.startup"}
        async def send(_):
            pass
        with self.assertRaisesRegex(RuntimeError, "host failed"):
            asyncio.run(ProcedureMiddleware(app, retriever=runtime)(
                {"type": "lifespan"}, receive, send,
            ))
        runtime.start.assert_called_once()
        runtime.stop.assert_called_once()


class GitHubPublisherAuthTests(unittest.TestCase):
    def setUp(self):
        self.environment = {
            "GITHUB_ACTIONS": "true",
            "ACTIONS_ID_TOKEN_REQUEST_URL":
                "https://pipelines.actions.githubusercontent.com/job/idtoken?api-version=2",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "local-test-request-authorization",
        }

    def test_each_sdk_assertion_request_fetches_fresh_bounded_oidc_assertion(self):
        opener = Mock()
        response = opener.open.return_value.__enter__ = Mock()
        response.return_value.read.side_effect = [
            b'{"value":"header.first.signature"}', b'{"value":"header.second.signature"}',
        ]
        opener.open.return_value.__exit__ = Mock(return_value=False)
        with patch.dict(os.environ, self.environment, clear=True), patch(
            "procedure_publisher_auth.urllib.request.build_opener", return_value=opener,
        ):
            assertion = github_assertion_callback(3)
            opener.open.assert_not_called()
            self.assertEqual(assertion(), "header.first.signature")
            self.assertEqual(assertion(), "header.second.signature")
        self.assertEqual(opener.open.call_count, 2)
        request = opener.open.call_args.args[0]
        self.assertIn("audience=api%3A%2F%2FAzureADTokenExchange", request.full_url)
        self.assertEqual(opener.open.call_args.kwargs["timeout"], 3)
        response.return_value.read.assert_called_with(MAX_ASSERTION_RESPONSE_BYTES + 1)

    def test_non_github_or_insecure_endpoints_are_rejected_before_request(self):
        for url in (
            "http://pipelines.actions.githubusercontent.com/job",
            "https://untrusted.example.com/job",
            "https://pipelines.actions.githubusercontent.com.untrusted.example/job",
            "https://user:secret@pipelines.actions.githubusercontent.com/job",
            "https://pipelines.actions.githubusercontent.com:8443/job",
        ):
            with self.subTest(url=url), patch.dict(
                os.environ, {**self.environment, "ACTIONS_ID_TOKEN_REQUEST_URL": url}, clear=True,
            ), self.assertRaises(CorpusInvalid):
                github_assertion_callback(3)
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(CorpusInvalid):
            github_assertion_callback(3)

    def test_assertion_failure_is_redacted_and_redirects_are_disabled(self):
        opener = Mock()
        opener.open.side_effect = OSError("URL and local-test-request-authorization")
        with patch.dict(os.environ, self.environment, clear=True), patch(
            "procedure_publisher_auth.urllib.request.build_opener", return_value=opener,
        ) as build:
            assertion = github_assertion_callback(1)
            handler = build.call_args.args[0]
            self.assertIsNone(handler.redirect_request(None, None, 302, "", {}, "https://other/"))
            with self.assertRaises(CorpusInvalid) as raised:
                assertion()
            self.assertNotIn("local-test-request", str(raised.exception))
            self.assertNotIn("URL", str(raised.exception))


@unittest.skipUnless(os.getenv("PROCEDURE_TEST_REDIS_SERVER"), "set PROCEDURE_TEST_REDIS_SERVER for real Redis")
class RealRedisTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scratch = ROOT / "tests" / (".scratch-redis-" + uuid4().hex)
        cls.scratch.mkdir()
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            cls.port = sock.getsockname()[1]
        cls.process = subprocess.Popen([
            str(Path(os.environ["PROCEDURE_TEST_REDIS_SERVER"]).resolve()),
            "--bind", "127.0.0.1", "--port", str(cls.port), "--protected-mode", "yes",
            "--save", "", "--appendonly", "no", "--dir", str(cls.scratch),
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", cls.port), timeout=.1):
                    break
            except OSError:
                time.sleep(.05)
        else:
            cls.process.terminate()
            cls.process.wait(timeout=5)
            shutil.rmtree(cls.scratch)
            raise RuntimeError("Own loopback Redis failed to start")

    @classmethod
    def tearDownClass(cls):
        cls.process.terminate()
        cls.process.wait(timeout=5)
        shutil.rmtree(cls.scratch)

    def setUp(self):
        self.client, _ = create_client(RedisConfig("127.0.0.1", self.port, local_test=True))
        self.addCleanup(close_client, self.client, None)
        self.keys = Keys(SOURCE, ORG + "-" + uuid4().hex)
        value = read_json_bytes(release(now=datetime.now(timezone.utc)).raw)
        # Separate namespaces per test; never flush a shared database.
        curation = value["curation"]
        curation["organization_namespace"] = self.keys.organization
        corpus = value["corpus"]
        corpus["organization_namespace"] = self.keys.organization
        corpus["curation_revision"] = revision(curation)
        corpus["corpus_revision"] = revision({k: v for k, v in corpus.items() if k != "corpus_revision"})
        self.value = build_release(
            corpus, curation, source_commit=value["source_commit"],
            source_checked_at=value["source_checked_at"],
            owner=value["approval"]["owner"], review_reference=value["approval"]["review_reference"],
            reviewed_at=value["approval"]["reviewed_at"], effective_at=value["effective_at"],
            valid_until=value["valid_until"],
        )
        self.publisher = Publisher(self.client, self.keys)
        self.store = RedisStore(self.client, self.keys)

    def publish(self, generation=0):
        return self.publisher.commit("publish", expected_generation=generation, raw=self.value.raw)

    def limited_publisher(self, *writes):
        from redis import Redis
        username = "publisher-" + uuid4().hex
        self.client.execute_command(
            "ACL", "SETUSER", username, "on", ">local-test-only",
            "~" + self.keys.prefix + "*", "&" + self.keys.channel,
            "+getrange", "+get", "+strlen", "+type", "+sismember", "+time", "+eval",
            "+client|setinfo", "+hello", "+auth", "+ping", *writes,
        )
        client = Redis(
            host="127.0.0.1", port=self.port, username=username, password="local-test-only",
            socket_timeout=1, socket_connect_timeout=1,
        )
        self.addCleanup(close_client, client, None)
        return client

    def test_missing_set_permission_never_mutates_tombstones_or_control(self):
        self.publish()
        publisher = Publisher(self.limited_publisher("+sadd", "+publish"), self.keys)
        for action in ("withdraw", "revoke", "rollback", "publish"):
            with self.subTest(action=action):
                before = (
                    self.client.get(self.keys.active),
                    self.client.smembers(self.keys.revoked),
                    digest(self.client.get(self.keys.release(self.value.revision))),
                )
                with self.assertRaises(CorpusInvalid):
                    publisher.commit(
                        action, expected_generation=1,
                        revision="f" * 64 if action == "revoke" else self.value.revision,
                        raw=self.value.raw if action in ("publish", "rollback") else None,
                    )
                after = (
                    self.client.get(self.keys.active),
                    self.client.smembers(self.keys.revoked),
                    digest(self.client.get(self.keys.release(self.value.revision))),
                )
                self.assertEqual(after, before)

    def test_missing_sadd_permission_never_leaves_an_immutable_publish_write(self):
        self.publish()
        value = read_json_bytes(self.value.raw)
        value["approval"]["review_reference"] = "new release for preflight test"
        value["release_revision"] = revision({
            k: v for k, v in value.items() if k != "release_revision"
        })
        replacement = validate_release(canonical(value), SOURCE, self.keys.organization)
        before_control = self.client.get(self.keys.active)
        before_ledger = self.client.smembers(self.keys.revoked)
        publisher = Publisher(self.limited_publisher("+set", "+publish"), self.keys)
        with self.assertRaises(CorpusInvalid):
            publisher.commit("publish", expected_generation=1, raw=replacement.raw)
        self.assertFalse(self.client.exists(self.keys.release(replacement.revision)))
        self.assertEqual(self.client.get(self.keys.active), before_control)
        self.assertEqual(self.client.smembers(self.keys.revoked), before_ledger)

    def test_notification_permission_remains_best_effort_after_commit(self):
        publisher = Publisher(self.limited_publisher("+set", "+sadd"), self.keys)
        receipt = publisher.commit("publish", expected_generation=0, raw=self.value.raw)
        self.assertTrue(receipt["committed"])
        self.assertFalse(receipt["notification_published"])
        self.assertEqual(self.store.control().generation, 1)
        self.assertEqual(self.store.release(self.value.revision), self.value.raw)

    def test_cli_missing_set_returns_nonzero_without_authority_mutation(self):
        self.publish()
        limited = self.limited_publisher("+sadd", "+publish")
        before = (self.client.get(self.keys.active), self.client.smembers(self.keys.revoked))
        spec = importlib.util.spec_from_file_location(
            "procedure_release_cli_regression", ROOT / "tools/procedure_release.py",
        )
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, {
            "PROCEDURE_REDIS_HOST": "127.0.0.1", "PROCEDURE_REDIS_PORT": str(self.port),
            "PROCEDURE_REDIS_LOCAL_TEST": "true", "PROCEDURE_REDIS_CLUSTER": "false",
        }), patch("procedure_redis.create_client", return_value=(limited, None)), patch(
            "sys.stdout", stdout,
        ), patch("sys.stderr", stderr):
            code = cli.main([
                "--source", SOURCE, "--organization", self.keys.organization,
                "withdraw", "--revision", self.value.revision, "--expected-generation", "1",
                "--owner", "test-procedure-owners", "--review-reference", "test-withdraw-review",
                "--reviewed-at", (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat(),
            ])
        self.assertEqual(code, 1)
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(json.loads(stderr.getvalue())["error"], "validation_or_publish_failed")
        self.assertEqual(
            (self.client.get(self.keys.active), self.client.smembers(self.keys.revoked)), before,
        )

    def test_publish_atomic_hint_immutable_idempotent_republish_and_cas(self):
        self.store.subscribe()
        # Drain the subscribe acknowledgement before waiting for the hint.
        self.store.notice(.2)
        receipt = self.publish()
        self.assertEqual(receipt["generation"], 1)
        self.assertTrue(receipt["notification_published"])
        self.assertEqual(self.store.notice(1), self.value.revision.encode())
        self.assertEqual(self.store.control().revision, self.value.revision)
        self.assertEqual(self.store.release(self.value.revision), self.value.raw)
        with self.assertRaises(CorpusInvalid):
            self.publish(0)
        self.assertEqual(self.publish(1)["generation"], 2)
        self.assertEqual(self.client.ttl(self.keys.active), -1)
        self.assertEqual(self.client.ttl(self.keys.release(self.value.revision)), -1)
        self.store.reset_subscription()

    def test_immutable_overwrite_refused_without_control_change(self):
        self.client.set(self.keys.release(self.value.revision), b"tampered")
        with self.assertRaises(CorpusInvalid):
            self.publish()
        self.assertFalse(self.client.exists(self.keys.active))
        self.assertEqual(self.client.get(self.keys.release(self.value.revision)), b"tampered")

    def test_withdrawal_is_permanent_and_rollback_to_revoked_is_blocked(self):
        self.publish()
        receipt = self.publisher.commit(
            "withdraw", expected_generation=1, revision=self.value.revision,
        )
        self.assertEqual(receipt["generation"], 2)
        with self.assertRaises(CorpusInvalid):
            self.store.control()
        for action in ("publish", "rollback"):
            with self.assertRaises(CorpusInvalid):
                self.publisher.commit(action, expected_generation=2, raw=self.value.raw)
        self.assertTrue(self.client.sismember(self.keys.revoked, self.value.revision))
        self.assertEqual(validate_control(self.client.get(self.keys.active)).generation, 2)

    def test_inactive_revoke_preserves_active_and_prevents_future_promotion(self):
        self.publish()
        self.publisher.commit("revoke", expected_generation=1, revision="b" * 64)
        self.assertEqual(self.store.control().generation, 2)
        self.assertTrue(self.client.sismember(self.keys.revoked, "b" * 64))
        self.assertEqual(self.publish(2)["generation"], 3)
        self.assertTrue(self.client.sismember(self.keys.revoked, "b" * 64))

    def test_simultaneous_publishers_one_cas_wins(self):
        self.publish()
        def attempt(_):
            try:
                return self.publish(1)["generation"]
            except CorpusInvalid:
                return "conflict"
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(list(pool.map(attempt, range(2))), [2, "conflict"])

    def test_corruption_and_eviction_fail_closed(self):
        self.publish()
        self.client.delete(self.keys.revoked)
        with self.assertRaises(CorpusInvalid):
            self.store.control()
        with self.assertRaises(CorpusInvalid):
            self.publish(1)
        self.client.set(self.keys.active, b" " * (MAX_CONTROL_BYTES + 1))
        with self.assertRaises(CorpusInvalid):
            self.store.control()

    def test_approved_rollback_to_nonrevoked_release_and_runtime_withdrawal(self):
        self.publish()
        first = self.value
        raw = read_json_bytes(first.raw)
        raw["approval"]["review_reference"] = "second-review"
        raw["release_revision"] = revision({k: v for k, v in raw.items() if k != "release_revision"})
        second = validate_release(canonical(raw), SOURCE, self.keys.organization)
        self.publisher.commit("publish", expected_generation=1, raw=second.raw)
        self.publisher.commit("rollback", expected_generation=2, raw=first.raw)
        self.assertEqual(self.store.control().revision, first.revision)
        self.assertEqual(self.store.control().generation, 3)
        # Hydrate from this test's isolated scope, with a matching local alias catalog.
        path = self.scratch / ("curation-" + uuid4().hex + ".json")
        path.write_bytes(canonical(first.curation))
        runtime = DistributedRetriever(
            replace(CONFIG, curation_path=path, organization_namespace=self.keys.organization),
            RedisConfig("127.0.0.1", self.port, local_test=True),
        )
        runtime.reconcile(self.store)
        alias = first.curation["topics"][0]["questions"][0]
        self.assertEqual(runtime.query_response(alias)[0], 200)
        self.publisher.commit("withdraw", expected_generation=3, revision=first.revision)
        runtime.reconcile(self.store)
        self.assertEqual(runtime.query_response(alias)[0], 503)
        self.assertEqual(runtime.status()["last_error"], "invalid_authority")

    def test_official_streaming_provider_renews_and_cleanup_stops_its_thread(self):
        from redis import Redis
        from redis.auth.token_manager import RetryPolicy, TokenManagerConfig
        from redis_entraid.cred_provider import EntraIdCredentialsProvider

        username = "local-test-" + uuid4().hex
        # Synthetic loopback-only authentication, not a real Entra token/identity.
        password = "local-test-only"
        self.client.execute_command(
            "ACL", "SETUSER", username, "on", ">" + password,
            "~*", "+get", "+ping", "+client|setinfo",
        )
        idp = Mock()
        def request_token(force_refresh=False):
            token = Mock()
            issued = time.time() * 1000
            token.get_received_at_ms.return_value = issued
            token.get_expires_at_ms.return_value = issued + 500
            token.is_expired.return_value = False
            token.try_get.return_value = username
            token.get_value.return_value = password
            return token
        idp.request_token.side_effect = request_token
        provider = EntraIdCredentialsProvider(
            idp, TokenManagerConfig(.5, 0, 100, RetryPolicy(0, 0)),
        )
        client = Redis(
            host="127.0.0.1", port=self.port, credential_provider=provider,
            socket_timeout=1, socket_connect_timeout=1,
        )
        try:
            self.assertTrue(client.ping())
            deadline = time.monotonic() + 3
            while idp.request_token.call_count < 3 and time.monotonic() < deadline:
                time.sleep(.02)
            self.assertGreaterEqual(idp.request_token.call_count, 3)
            self.assertTrue(client.ping())  # exercise pool reauthentication after renewal
            loop = provider._token_mgr._init_timer._loop
            async def owner():
                return threading.current_thread()
            thread = asyncio.run_coroutine_threadsafe(owner(), loop).result(2)
        finally:
            close_client(client, provider)
        self.assertFalse(thread.is_alive())
        self.assertTrue(loop.is_closed())
        idp._app.close.assert_called_once()

    def test_production_factory_tls_identity_exclusions_and_cluster_selection(self):
        fake_env = {
            "AZURE_CLIENT_ID": "00000000-0000-0000-0000-000000000001",
            "AZURE_TENANT_ID": "00000000-0000-0000-0000-000000000002",
            "AZURE_FEDERATED_TOKEN_FILE": str(self.scratch / "never-read-token"),
        }
        with patch.dict(os.environ, fake_env, clear=True):
            for identity, expected in (
                ("workload", "WorkloadIdentityCredential"),
                ("managed", "ManagedIdentityCredential"),
            ):
                client, provider = create_client(RedisConfig(
                    "placeholder.redis.azure.net", identity=identity,
                ))
                try:
                    self.assertEqual(
                        [type(c).__name__ for c in provider._idp._app.credentials], [expected],
                    )
                    options = client.connection_pool.connection_kwargs
                    self.assertTrue(options["ssl_check_hostname"])
                    self.assertEqual(options["ssl_cert_reqs"], "required")
                    self.assertEqual(options["socket_timeout"], 3)
                    self.assertEqual(options["protocol"], 3)
                    self.assertFalse(provider.is_streaming())  # no token request at construction
                finally:
                    close_client(client, provider)
            with patch("redis.RedisCluster") as constructor:
                client, provider = create_client(RedisConfig(
                    "placeholder.redis.azure.net", cluster=True,
                ))
                self.assertIsNone(constructor.call_args.kwargs["load_balancing_strategy"])
                self.assertFalse(constructor.call_args.kwargs["dynamic_startup_nodes"])
                self.assertTrue(constructor.call_args.kwargs["ssl"])
                self.assertTrue(constructor.call_args.kwargs["ssl_check_hostname"])
                self.assertEqual(constructor.call_args.kwargs["ssl_cert_reqs"], "required")
                self.assertTrue(callable(constructor.call_args.kwargs["address_remap"]))
                close_client(client, provider)

    def test_cluster_tls_mapper_reconnect_uses_fresh_dns_and_preserves_verification(self):
        options = {
            "host": "seed.redis.example", "port": 10000, "ssl": True,
            "ssl_check_hostname": True, "ssl_cert_reqs": "required",
        }
        with patch("redis.RedisCluster") as constructor, patch(
            "procedure_redis.socket.getaddrinfo",
        ) as resolve:
            resolve.return_value = [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.18", 0)),
            ]
            _create_cluster_client(options, None)
            first = constructor.call_args.kwargs["address_remap"]
            resolve.assert_not_called()
            self.assertEqual(first(("203.0.113.18", 8502)), ("seed.redis.example", 8502))
            resolve.return_value = [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("203.0.113.19", 0)),
            ]
            _create_cluster_client(options, None)
            second = constructor.call_args.kwargs["address_remap"]
            self.assertIsNot(first, second)
            self.assertEqual(second(("203.0.113.18", 8502)), ("203.0.113.18", 8502))
            self.assertEqual(second(("203.0.113.19", 8502)), ("seed.redis.example", 8502))
            for call in constructor.call_args_list:
                self.assertTrue(call.kwargs["ssl"])
                self.assertTrue(call.kwargs["ssl_check_hostname"])
                self.assertEqual(call.kwargs["ssl_cert_reqs"], "required")
                self.assertFalse(call.kwargs["dynamic_startup_nodes"])

    def test_local_cluster_factory_does_not_install_or_resolve_tls_remapper(self):
        with patch("redis.RedisCluster") as constructor, patch(
            "procedure_redis.socket.getaddrinfo", side_effect=AssertionError("unexpected DNS"),
        ) as resolve:
            client, provider = create_client(RedisConfig(
                "127.0.0.1", 10000, local_test=True, cluster=True,
            ))
            self.assertNotIn("address_remap", constructor.call_args.kwargs)
            resolve.assert_not_called()
            close_client(client, provider)

    def test_explicit_github_publisher_uses_official_renewable_assertion_credential(self):
        from azure.identity import ClientAssertionCredential
        environment = {
            "GITHUB_ACTIONS": "true",
            "ACTIONS_ID_TOKEN_REQUEST_URL":
                "https://pipelines.actions.githubusercontent.com/job/idtoken",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "local-test-request-authorization",
            "AZURE_CLIENT_ID": "00000000-0000-0000-0000-000000000001",
            "AZURE_TENANT_ID": "00000000-0000-0000-0000-000000000002",
        }
        with patch.dict(os.environ, environment, clear=True), patch(
            "procedure_publisher_auth.urllib.request.build_opener",
        ) as opener:
            provider = create_github_provider(3)
            try:
                self.assertIsInstance(provider._idp._app, ClientAssertionCredential)
                self.assertFalse(provider.is_streaming())
                opener.return_value.open.assert_not_called()
            finally:
                close_client(None, provider)
            with self.assertRaises(CorpusInvalid):
                create_client(RedisConfig("127.0.0.1", local_test=True), github_oidc=True)

    def test_least_privilege_runtime_acl_reads_and_subscribes_but_cannot_write(self):
        from redis import Redis
        from redis.exceptions import NoPermissionError

        self.publish()
        username = "reader-" + uuid4().hex
        self.client.execute_command(
            "ACL", "SETUSER", username, "on", ">local-test-only",
            "~" + self.keys.active, "~" + self.keys.revoked, "~" + self.keys.prefix + "release:*",
            "&" + self.keys.channel,
            "+getrange", "+sismember", "+subscribe", "+unsubscribe", "+ping", "+client|setinfo",
        )
        reader = Redis(
            host="127.0.0.1", port=self.port, username=username, password="local-test-only",
            socket_timeout=1, socket_connect_timeout=1,
        )
        store = RedisStore(reader, self.keys)
        try:
            self.assertEqual(store.control().revision, self.value.revision)
            self.assertEqual(store.release(self.value.revision), self.value.raw)
            store.subscribe()
            store.notice(.1)
            self.publish(1)
            self.assertEqual(store.notice(1), self.value.revision.encode())
            for command in (
                ("SET", self.keys.active, "bad"), ("PUBLISH", self.keys.channel, "bad"),
                ("EVAL", "return 1", 0),
            ):
                with self.assertRaises(NoPermissionError):
                    reader.execute_command(*command)
            with self.assertRaises(NoPermissionError):
                reader.getrange("unrelated-scope", 0, 10)
        finally:
            store.close()

    def test_real_oss_cluster_same_slot_publish_hydrate_and_withdraw(self):
        from redis import Redis

        processes, nodes, ports = [], [], []
        try:
            for number in range(3):
                for _ in range(100):
                    port = 20000 + int(uuid4().hex[:6], 16) % 10000
                    try:
                        with socket.socket() as data, socket.socket() as bus:
                            data.bind(("127.0.0.1", port))
                            bus.bind(("127.0.0.1", port + 10000))
                        break
                    except OSError:
                        continue
                else:
                    raise RuntimeError("Unable to allocate owned cluster ports")
                directory = self.scratch / ("cluster-" + uuid4().hex)
                directory.mkdir()
                process = subprocess.Popen([
                    str(Path(os.environ["PROCEDURE_TEST_REDIS_SERVER"]).resolve()),
                    "--bind", "127.0.0.1", "--port", str(port),
                    "--protected-mode", "yes", "--save", "", "--appendonly", "no",
                    "--dir", str(directory), "--cluster-enabled", "yes",
                    "--cluster-config-file", "nodes.conf", "--cluster-node-timeout", "1000",
                ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                processes.append(process)
                node = Redis(host="127.0.0.1", port=port, socket_timeout=1)
                nodes.append(node)
                ports.append(port)
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    try:
                        node.ping()
                        break
                    except Exception:
                        time.sleep(.05)
                else:
                    raise RuntimeError("Owned cluster node failed to start")
                node.execute_command(
                    "CLUSTER", "ADDSLOTSRANGE",
                    number * 16384 // 3, (number + 1) * 16384 // 3 - 1,
                )
            for port in ports[1:]:
                nodes[0].execute_command("CLUSTER", "MEET", "127.0.0.1", port)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if all(b"cluster_state:ok" in n.execute_command("CLUSTER", "INFO") for n in nodes):
                    break
                time.sleep(.1)
            else:
                raise RuntimeError("Owned cluster failed to converge")
            client, provider = create_client(RedisConfig(
                "127.0.0.1", ports[0], local_test=True, cluster=True,
            ))
            store = RedisStore(client, self.keys, provider)
            try:
                publisher = Publisher(client, self.keys)
                publisher.commit("publish", expected_generation=0, raw=self.value.raw)
                self.assertEqual(store.control().revision, self.value.revision)
                self.assertEqual(store.release(self.value.revision), self.value.raw)
                store.subscribe()
                store.notice(.2)
                publisher.commit("publish", expected_generation=1, raw=self.value.raw)
                self.assertEqual(store.notice(1), self.value.revision.encode())
                publisher.commit("withdraw", expected_generation=2, revision=self.value.revision)
                with self.assertRaises(CorpusInvalid):
                    store.control()
            finally:
                store.close()
            self._assert_cluster_refresh_and_pubsub_are_isolated(nodes, ports[0])
        finally:
            for node in nodes:
                node.close()
            for process in processes:
                process.terminate()
                process.wait(timeout=5)

    def _assert_cluster_refresh_and_pubsub_are_isolated(self, nodes, seed_port):
        from redis.auth.token_manager import RetryPolicy, TokenManagerConfig
        from redis_entraid.cred_provider import EntraIdCredentialsProvider

        username = "cluster-reader-" + uuid4().hex
        for node in nodes:
            node.execute_command(
                "ACL", "SETUSER", username, "on", ">local-test-only",
                "~" + self.keys.active, "~" + self.keys.revoked,
                "~" + self.keys.prefix + "release:*", "&" + self.keys.channel,
                "+getrange", "+sismember", "+subscribe", "+unsubscribe", "+ping",
                "+client|setinfo", "+cluster|slots", "+command", "+auth", "+hello",
            )
        providers = []
        def factory():
            idp = Mock()
            def request_token(force_refresh=False):
                issued = time.time() * 1000
                token = Mock()
                token.get_received_at_ms.return_value = issued
                token.get_expires_at_ms.return_value = issued + 1000
                token.is_expired.return_value = False
                token.try_get.return_value = username
                token.get_value.return_value = "local-test-only"
                return token
            idp.request_token.side_effect = request_token
            provider = EntraIdCredentialsProvider(
                idp, TokenManagerConfig(.5, 0, 100, RetryPolicy(0, 0)),
            )
            providers.append(provider)
            client = _create_cluster_client({
                "host": "127.0.0.1", "port": seed_port, "credential_provider": provider,
                "protocol": 3, "socket_timeout": 1, "socket_connect_timeout": 1,
            }, provider)
            return client, provider
        client, provider = factory()
        store = RedisStore(client, self.keys, provider, subscription_factory=factory)
        loops = []
        try:
            # Discovery and data pools must keep their listener when RESP3
            # Pub/Sub registers its independent active-connection AUTH callback.
            store.subscribe()
            store.notice(.1)
            self.assertEqual(len(providers), 2)
            self.assertIsNot(providers[0], providers[1])
            client.nodes_manager.initialize()  # exercise topology rediscovery too
            pools = [
                n.redis_connection.connection_pool for n in client.get_primaries()
            ]
            self.assertEqual(len(pools), 3)
            callbacks = []
            for pool in pools:
                wrapped = Mock(wraps=pool.re_auth_callback)
                pool.re_auth_callback = wrapped
                callbacks.append(wrapped)
            subscription_connection = store.subscription.connection
            send = Mock(wraps=subscription_connection.send_command)
            subscription_connection.send_command = send
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                if all(c.called for c in callbacks) and any(
                    call.args[0] == "AUTH" for call in send.call_args_list
                ):
                    break
                time.sleep(.02)
            self.assertTrue(all(c.called for c in callbacks))
            self.assertTrue(any(call.args[0] == "AUTH" for call in send.call_args_list))
            self.assertEqual(store.release(self.value.revision), self.value.raw)
            # All three primary connections still work after renewal.
            self.assertTrue(all(client.ping(target_nodes=n) for n in client.get_primaries()))
            nodes[0].publish(self.keys.channel, self.value.revision)
            self.assertEqual(store.notice(1), self.value.revision.encode())
            for current in providers:
                loop = current._token_mgr._init_timer._loop
                loops.append(loop)
        finally:
            store.close()
        self.assertTrue(all(loop.is_closed() for loop in loops))
