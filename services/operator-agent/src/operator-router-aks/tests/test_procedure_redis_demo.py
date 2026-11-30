import asyncio
import importlib
import json
import os
import queue
import socket
import subprocess
import sys
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from procedure_corpus import canonical
from procedure_release import validate_control
from tools import procedure_redis_demo as demo

BINARY = os.getenv("PROCEDURE_TEST_REDIS_SERVER", str(ROOT / ".venv-redis/bin/redis-server"))
HAS_REDIS_SERVER = Path(BINARY).is_file() and os.access(BINARY, os.X_OK)


class DemoValidationTests(unittest.TestCase):
    def test_missing_dependency_is_actionable_and_launches_nothing(self):
        real_import = importlib.import_module
        for dependency in ("redis", "uvicorn"):
            def missing(name):
                if name == dependency:
                    raise ModuleNotFoundError(dependency)
                return real_import(name)
            with self.subTest(dependency=dependency), patch.object(
                demo.importlib, "import_module", side_effect=missing,
            ), patch.object(demo.subprocess, "Popen") as process:
                with self.assertRaisesRegex(demo.DemoError, "requirements-redis-demo.txt"):
                    demo.Demo(BINARY, port=0).__enter__()
                process.assert_not_called()

    @unittest.skipUnless(HAS_REDIS_SERVER, "set PROCEDURE_TEST_REDIS_SERVER for owned Redis")
    def test_invalid_binary_and_occupied_ports_cleanup_without_touching_listener(self):
        with self.assertRaisesRegex(demo.DemoError, "binary"):
            with demo.Demo(ROOT / "nonexistent-demo-redis", port=0):
                self.fail("missing binary accepted")
        for endpoint in ("port", "redis_port"):
            with self.subTest(endpoint=endpoint), socket.socket() as owner:
                owner.bind(("127.0.0.1", 0))
                owner.listen()
                port = owner.getsockname()[1]
                trial = demo.Demo(BINARY, **{"port": 0, endpoint: port})
                with self.assertRaisesRegex(demo.DemoError, "cannot be bound"):
                    with trial:
                        self.fail("occupied port accepted")
                self.assertIsNone(trial.process)
                self.assertFalse(trial.state.exists())
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    connection, _ = owner.accept()
                    connection.close()

    @unittest.skipUnless(HAS_REDIS_SERVER, "set PROCEDURE_TEST_REDIS_SERVER for owned Redis")
    def test_child_early_exit_and_startup_interruption_are_cleaned(self):
        trial = demo.Demo("/usr/bin/false", port=0)
        with self.assertRaisesRegex(demo.DemoError, "exited during startup"):
            with trial:
                self.fail("exited server accepted")
        self.assertIsNotNone(trial.process.poll())
        self.assertFalse(trial.state.exists())
        trial = demo.Demo(BINARY, port=0)
        with patch.object(demo, "demo_releases", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                trial.__enter__()
        self.assertIsNotNone(trial.process.poll())
        self.assertFalse(trial.state.exists())

    @unittest.skipUnless(HAS_REDIS_SERVER, "set PROCEDURE_TEST_REDIS_SERVER for owned Redis")
    def test_port_race_refuses_writes_and_cleans_only_owned_child(self):
        from unittest.mock import Mock
        client = Mock()
        client.info.return_value = {"process_id": -1}
        trial = demo.Demo(BINARY, port=0)
        with patch.object(demo, "create_client", return_value=(client, None)):
            with self.assertRaisesRegex(demo.DemoError, "another process"):
                trial.__enter__()
        client.eval.assert_not_called()
        client.set.assert_not_called()
        self.assertFalse(trial.state.exists())
        self.assertIsNotNone(trial.process.poll())

    @unittest.skipUnless(HAS_REDIS_SERVER, "set PROCEDURE_TEST_REDIS_SERVER for owned Redis")
    def test_real_demo_initialization_never_imports_cloud_or_main(self):
        real_import = __import__
        blocked = ("azure", "redis_entraid", "agent_framework", "msal", "main",
                   "workiq_client", "shifts_client")
        def guarded(name, *args, **kwargs):
            if any(name == item or name.startswith(item + ".") for item in blocked):
                raise AssertionError(f"Local demo imported external backend: {name}")
            return real_import(name, *args, **kwargs)
        with patch("builtins.__import__", side_effect=guarded):
            with demo.Demo(BINARY, port=0) as trial:
                trial.retriever.start()
                deadline = time.monotonic() + 5
                while trial.retriever.status()["status"] != "healthy":
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(.03)
                code, payload = trial.retriever.query_response(demo.QUESTION)
                self.assertEqual(code, 200)
                self.assertIn("BLUE", payload["output_text"])
                self.assertFalse(trial.retriever.config.corpus_path.exists())

    def test_boundary_rejects_browser_and_nonloopback(self):
        calls = []
        async def next_app(*_):
            calls.append(True)
        async def run(scope):
            messages = []
            async def receive():
                return {"type": "http.request", "body": b""}
            async def send(message):
                messages.append(message)
            await demo.LocalBoundary(next_app, 8765)(scope, receive, send)
            return messages[0]["status"]
        base = {
            "type": "http", "client": ("127.0.0.1", 1234),
            "headers": [(b"host", b"127.0.0.1:8765")],
        }
        for changes in (
            {"client": ("192.0.2.3", 1234)},
            {"headers": [(b"host", b"remote.example:8765")]},
            {"headers": base["headers"] + [(b"origin", b"http://evil.example")]},
            {"headers": base["headers"] + [(b"referer", b"http://evil.example")]},
            {"headers": base["headers"] * 2},
        ):
            self.assertEqual(asyncio.run(run({**base, **changes})), 403)
        self.assertFalse(calls)


@unittest.skipUnless(HAS_REDIS_SERVER, "set PROCEDURE_TEST_REDIS_SERVER for owned Redis")
class DemoHTTPTests(unittest.TestCase):
    def request(self, method, path, payload=None, headers=None):
        connection = HTTPConnection("127.0.0.1", self.details["base_url"].rsplit(":", 1)[1],
                                    timeout=4)
        try:
            body = canonical(payload) if isinstance(payload, dict) else payload
            connection.request(method, path, body=body, headers=headers or {})
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def wait_generation(self, generation, *, withdrawn=False):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            code, status = self.request("GET", "/procedures/status")
            if withdrawn:
                if (
                    code == 503 and status["observed_generation"] == generation
                    and status["observed_control_status"] == "withdrawn"
                ):
                    return status
            elif code == 200 and status["generation"] == generation:
                self.assertEqual(status["status"], "healthy")
                return status
            time.sleep(.03)
        self.fail(f"hydration deadline exceeded: {code}, {status}")

    def test_interactive_real_http_publish_rollback_withdraw_and_owned_cleanup(self):
        # A second independently owned Redis is a sentinel for cleanup isolation.
        with demo.Demo(BINARY, port=0) as sentinel:
            before = sentinel.client.get(sentinel.keys.active)
            process = subprocess.Popen(
                [sys.executable, str(ROOT / "tools/procedure_redis_demo.py"),
                 "--redis-server", BINARY, "--port", "0"],
                cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )
            lines = queue.Queue()
            def collect():
                for line in process.stdout:
                    lines.put(line)
            reader = threading.Thread(target=collect, daemon=True)
            reader.start()
            self.details = None
            output = []
            try:
                deadline = time.monotonic() + 12
                while time.monotonic() < deadline:
                    try:
                        line = lines.get(timeout=.2)
                    except queue.Empty:
                        if process.poll() is not None:
                            break
                        continue
                    output.append(line)
                    if line.startswith('{"event": "ready"'):
                        self.details = json.loads(line)
                        break
                self.assertIsNotNone(self.details, "".join(output))
                pid = self.details["api_pid"]
                self.assertEqual(pid, process.pid)
                status = self.wait_generation(1)
                self.assertEqual(status["backend"], "redis")
                self.assertEqual(status["active_revision"], self.details["revisions"]["v1"])
                query = {
                    "input": demo.QUESTION, "retrieval_source": "curated_procedures",
                }
                headers = {"Content-Type": "application/json", "X-Mira-Local-Demo": "1"}
                def evidence(version, color, generation):
                    code, payload = self.request("POST", "/procedures/responses", query, headers)
                    self.assertEqual(code, 200, payload)
                    self.assertIn(color, payload["output_text"])
                    metadata = payload["retrieval"]
                    self.assertEqual(metadata["generation"], generation)
                    self.assertEqual(metadata["release_revision"], self.details["revisions"][version])
                    self.assertTrue(metadata["evidence"])
                    self.assertEqual(metadata["evidence"][0]["document_id"], "synthetic-notebook.md")
                    self.assertIn("sha256:", payload["output_text"])
                    self.assertEqual(self.request("GET", "/health")[1]["api_pid"], pid)
                    return metadata["evidence"][0]["content_revision"]
                first_hash = evidence("v1", "BLUE", 1)
                code, automatic = self.request(
                    "POST", "/responses", {"input": demo.QUESTION}, headers,
                )
                self.assertEqual(code, 200)
                self.assertEqual(automatic["retrieval"]["generation"], 1)
                self.assertEqual(self.request(
                    "POST", "/responses", {"input": "Who is on shift?"}, headers,
                )[0], 404)
                # Strict local controls cannot supply paths, code, remote endpoints or approval.
                for payload, expected in (
                    ({"expected_generation": True}, 400),
                    ({"expected_generation": 0}, 400),
                    ({"expected_generation": 1, "corpus_path": "/private/data"}, 400),
                    (b'{"expected_generation":1,"expected_generation":1}', 400),
                    (b"x" * 1025, 413),
                ):
                    self.assertEqual(self.request(
                        "POST", "/demo/publish-v2", payload, headers,
                    )[0], expected)
                self.assertEqual(self.request(
                    "POST", "/demo/publish-v2", {"expected_generation": 1},
                    {"Content-Type": "application/json"},
                )[0], 415)
                self.assertEqual(self.request(
                    "POST", "/demo/publish-v2", {"expected_generation": 1},
                    {**headers, "Origin": "http://untrusted.example"},
                )[0], 403)
                self.assertEqual(self.request(
                    "POST", "/demo/publish-v2", {"expected_generation": 1}, headers,
                )[0], 202)
                self.wait_generation(2)
                self.assertNotEqual(evidence("v2", "GREEN", 2), first_hash)
                self.assertEqual(self.request(
                    "POST", "/demo/rollback-v1", {"expected_generation": 1}, headers,
                )[0], 409)
                self.assertEqual(self.request(
                    "POST", "/demo/rollback-v1", {"expected_generation": 2}, headers,
                )[0], 202)
                self.wait_generation(3)
                self.assertEqual(evidence("v1", "BLUE", 3), first_hash)
                self.assertEqual(self.request(
                    "POST", "/demo/withdraw", {"expected_generation": 3}, headers,
                )[0], 202)
                self.wait_generation(4, withdrawn=True)
                for endpoint, payload in (
                    ("/procedures/responses", query), ("/responses", {"input": demo.QUESTION}),
                ):
                    code, result = self.request("POST", endpoint, payload, headers)
                    self.assertEqual(code, 503)
                    self.assertEqual(result["retrieval"]["evidence"], [])
                self.assertEqual(self.request(
                    "POST", "/demo/rollback-v1", {"expected_generation": 4}, headers,
                )[0], 409)
                self.assertEqual(self.request("GET", "/health")[1]["api_pid"], pid)
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
                    self.fail("Foreground demo did not stop gracefully")
                reader.join(timeout=2)
                process.stdout.close()
            self.assertEqual(process.returncode, 0, "".join(output) + "".join(lines.queue))
            self.assertFalse(Path(self.details["state_directory"]).exists())
            with self.assertRaises(ProcessLookupError):
                os.kill(self.details["redis_pid"], 0)
            self.assertIsNone(sentinel.process.poll())
            self.assertEqual(sentinel.client.get(sentinel.keys.active), before)
            self.assertEqual(validate_control(before).generation, 1)


if __name__ == "__main__":
    unittest.main()
