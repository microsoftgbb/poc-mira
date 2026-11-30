#!/usr/bin/env python3
"""Foreground, loopback-only trial of the real procedure distribution runtime."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from procedure_corpus import AUTHORITY, CorpusInvalid, build_corpus, canonical, read_json_bytes
from procedure_distribution import DistributedRetriever
from procedure_http import ProcedureMiddleware, _send_response
from procedure_publisher import Publisher
from procedure_redis import RedisConfig, create_client
from procedure_release import Keys, build_release, validate_control
from procedure_retrieval import ProcedureConfig

QUESTION = "What color is the synthetic demo notebook?"
SOURCE = "local-demo/synthetic-notebook"


class DemoError(RuntimeError):
    """An actionable local startup failure."""


def dependencies():
    try:
        redis = importlib.import_module("redis")
        uvicorn = importlib.import_module("uvicorn")
    except ImportError as exc:
        raise DemoError(
            "Missing local demo dependency. Run: uv pip install --python "
            ".venv-redis/bin/python -r requirements-redis-demo.txt"
        ) from exc
    return redis, uvicorn


def bind_loopback(port):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.bind(("127.0.0.1", port))
    except OSError as exc:
        listener.close()
        raise DemoError(f"Loopback port {port} cannot be bound: {exc.strerror}") from exc
    return listener


def demo_releases(state, organization):
    """Generate only synthetic content; do not open any existing corpus/config."""
    curation = {
        "format_version": 1, "source_namespace": SOURCE,
        "organization_namespace": organization,
        "organization_name": "Synthetic Local Demo — Not a Real Organization",
        "authority": AUTHORITY, "documents": ["synthetic-notebook.md"],
        "topics": [{
            "id": "synthetic-notebook", "questions": [QUESTION],
            "search": "synthetic demo notebook color",
            "sections": {"synthetic-notebook.md": ["Synthetic notebook color"]},
        }],
    }
    catalog = state / "ownership-catalog.json"
    catalog.write_bytes(canonical(curation))
    now = datetime.now(timezone.utc)
    releases = {}
    for version, color in (("v1", "BLUE"), ("v2", "GREEN")):
        source = state / version
        source.mkdir()
        text = (
            "# Synthetic local demo notebook\n\n## Synthetic notebook color\n"
            f"The synthetic demo notebook color is {color}. Demo revision {version}.\n"
            "This invented notebook is harmless test evidence, not a real asset, "
            "personal record, operational instruction, or production approval.\n"
        )
        (source / "synthetic-notebook.md").write_text(text, encoding="utf-8")
        release = build_release(
            build_corpus(curation, source), curation,
            source_commit=("1" if version == "v1" else "2") * 40,
            source_checked_at=now.isoformat(),
            owner="SYNTHETIC-LOCAL-DEMO-OWNER-NOT-A-PRODUCTION-IDENTITY",
            review_reference=f"SYNTHETIC-DEMO-ONLY-{version}-NOT-PRODUCTION-APPROVAL",
            reviewed_at=now.isoformat(), effective_at=now.isoformat(),
            valid_until=(now + timedelta(hours=2)).isoformat(), now=now,
        )
        (state / f"release-{version}.json").write_bytes(release.raw)
        releases[version] = release
    return catalog, releases


class Demo:
    def __init__(self, binary, *, port=8765, redis_port=0):
        self.binary = Path(binary).expanduser().resolve()
        self.port, self.redis_port = port, redis_port
        self.state = ROOT / (".procedure-redis-demo-" + uuid4().hex)
        self.listener = self.process = self.client = self.retriever = self.log = None

    def __enter__(self):
        self.redis, self.uvicorn = dependencies()
        if not self.binary.is_file() or not os.access(self.binary, os.X_OK):
            raise DemoError("Redis server binary is missing or not executable; use --redis-server.")
        try:
            self.listener = bind_loopback(self.port)
            self.port = self.listener.getsockname()[1]
            self.state.mkdir(mode=0o700)
            # Redis cannot inherit a listening socket. Check its eventual process ID
            # before any writes so another process winning this bind race is untouched.
            with bind_loopback(self.redis_port) as reservation:
                self.redis_port = reservation.getsockname()[1]
            self.log = (self.state / "redis.log").open("wb")
            self.process = subprocess.Popen(
                [str(self.binary), "--bind", "127.0.0.1", "--port", str(self.redis_port),
                 "--protected-mode", "yes", "--save", "", "--appendonly", "no",
                 "--daemonize", "no", "--dir", str(self.state)],
                cwd=self.state, stdin=subprocess.DEVNULL, stdout=self.log,
                stderr=subprocess.STDOUT,
                env={"PATH": os.defpath, "HOME": str(self.state)},
            )
            config = RedisConfig(
                "127.0.0.1", self.redis_port, local_test=True, poll_seconds=1,
                max_stale_seconds=5, socket_timeout=.2,
            )
            self.client, _ = create_client(config)
            deadline = time.monotonic() + 5
            while True:
                if self.process.poll() is not None:
                    raise DemoError("Owned Redis exited during startup; check binary/port availability.")
                try:
                    info = self.client.info("server")
                except (self.redis.ConnectionError, self.redis.TimeoutError):
                    if time.monotonic() >= deadline:
                        raise DemoError("Owned loopback Redis did not become ready within 5 seconds.")
                    time.sleep(.03)
                    continue
                if info["process_id"] != self.process.pid:
                    raise DemoError("Redis port belongs to another process; refusing all writes.")
                break
            self.keys = Keys(SOURCE, "synthetic-local-demo-" + uuid4().hex)
            catalog, self.releases = demo_releases(self.state, self.keys.organization)
            self.publisher = Publisher(self.client, self.keys)
            self.publisher.commit(
                "publish", expected_generation=0, raw=self.releases["v1"].raw,
            )
            self.retriever = DistributedRetriever(
                ProcedureConfig(
                    catalog, self.state / "no-bundled-corpus.json", SOURCE,
                    self.keys.organization, source_mode="redis",
                ),
                config,
            )
            self.app = LocalBoundary(
                ProcedureMiddleware(DemoRoutes(self), retriever=self.retriever), self.port,
            )
            return self
        except BaseException:
            # Resource ownership cleanup must also run on Ctrl-C during startup.
            self.close()
            raise

    def __exit__(self, *_):
        self.close()

    def close(self):
        try:
            if self.retriever is not None:
                self.retriever.stop()
        finally:
            try:
                if self.client is not None:
                    self.client.close()
            finally:
                if self.process is not None and self.process.poll() is None:
                    self.process.terminate()
                    try:
                        self.process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        self.process.kill()
                        self.process.wait(timeout=5)
                if self.log is not None:
                    self.log.close()
                if self.listener is not None:
                    self.listener.close()
                if self.state.exists():
                    shutil.rmtree(self.state)

    def commit(self, action, generation):
        if action == "publish-v2":
            return self.publisher.commit(
                "publish", expected_generation=generation, raw=self.releases["v2"].raw,
            )
        if action == "rollback-v1":
            return self.publisher.commit(
                "rollback", expected_generation=generation, raw=self.releases["v1"].raw,
            )
        if action != "withdraw":
            raise CorpusInvalid("Unsupported local demo action.")
        control = validate_control(self.client.get(self.keys.active))
        return self.publisher.commit(
            "withdraw", expected_generation=generation, revision=control.revision,
        )

    def details(self):
        return {
            "mode": "SYNTHETIC LOCAL DEMO ONLY; no Azure activation",
            "api_pid": os.getpid(), "redis_pid": self.process.pid,
            "base_url": f"http://127.0.0.1:{self.port}",
            "redis_port": self.redis_port, "state_directory": str(self.state),
            "question": QUESTION,
            "revisions": {key: value.revision for key, value in self.releases.items()},
        }

    async def serve(self):
        server = self.uvicorn.Server(self.uvicorn.Config(
            self.app, host="127.0.0.1", port=self.port, lifespan="on",
            access_log=False, log_level="warning", proxy_headers=False,
            timeout_graceful_shutdown=5,
        ))
        task = asyncio.create_task(server.serve(sockets=[self.listener]))
        try:
            while not server.started and not task.done():
                await asyncio.sleep(.02)
            if server.started:
                print(json.dumps({"event": "ready", **self.details()}), flush=True)
            await task
            if not server.started:
                raise DemoError("Local ASGI server failed startup.")
        finally:
            if not task.done():
                server.should_exit = True
                await task


class LocalBoundary:
    def __init__(self, app, port):
        self.app, self.host = app, f"127.0.0.1:{port}".encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = scope.get("headers", [])
            hosts = [value for key, value in headers if key == b"host"]
            if (
                scope.get("client", ("",))[0] != "127.0.0.1"
                or hosts != [self.host]
                or any(key in (b"origin", b"referer") for key, _ in headers)
            ):
                await _send_response(send, 403, {"error": "literal_loopback_nonbrowser_only"})
                return
        await self.app(scope, receive, send)


class DemoRoutes:
    def __init__(self, demo):
        self.demo = demo
        self.lock = asyncio.Lock()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    deadline = time.monotonic() + 8
                    while self.demo.retriever.status()["status"] != "healthy":
                        if time.monotonic() >= deadline:
                            await send({
                                "type": "lifespan.startup.failed",
                                "message": "Initial Redis hydration did not complete.",
                            })
                            return
                        await asyncio.sleep(.03)
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        path, method = scope["path"], scope["method"]
        if path == "/health" and method == "GET":
            await _send_response(send, 200, self.demo.details())
            return
        if path not in ("/demo/publish-v2", "/demo/rollback-v1", "/demo/withdraw"):
            await _send_response(send, 404, {
                "error": "local_demo_only", "message": "No general router, SDK or cloud backend.",
            })
            return
        if method != "POST":
            await _send_response(send, 405, {"error": "POST_required"})
            return
        headers = dict(scope.get("headers", []))
        if (
            headers.get(b"x-mira-local-demo") != b"1"
            or headers.get(b"content-type") != b"application/json"
            or headers.get(b"content-encoding", b"identity") != b"identity"
        ):
            await _send_response(send, 415, {"error": "demo_header_and_uncompressed_JSON_required"})
            return
        body = bytearray()
        try:
            async with asyncio.timeout(3):
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    body.extend(message.get("body", b""))
                    if len(body) > 1024:
                        await _send_response(send, 413, {"error": "control_body_too_large"})
                        return
                    if not message.get("more_body", False):
                        break
        except TimeoutError:
            await _send_response(send, 408, {"error": "control_body_timeout"})
            return
        try:
            value = read_json_bytes(bytes(body))
            if (
                set(value) != {"expected_generation"}
                or type(value["expected_generation"]) is not int
                or not 1 <= value["expected_generation"] < 2**31 - 1
            ):
                raise CorpusInvalid("Expected one positive integer expected_generation.")
        except CorpusInvalid:
            await _send_response(send, 400, {"error": "invalid_control_shape"})
            return
        async with self.lock:
            try:
                receipt = await asyncio.to_thread(
                    self.demo.commit, path.rsplit("/", 1)[1], value["expected_generation"],
                )
            except (CorpusInvalid, self.demo.redis.RedisError):
                await _send_response(send, 409, {
                    "error": "commit_rejected_or_unknown",
                    "message": "Inspect /procedures/status before retrying; no automatic retry.",
                })
                return
        await _send_response(send, 202, {
            "receipt": receipt, "api_pid": os.getpid(),
            "message": "Redis committed; poll /procedures/status for asynchronous hydration.",
        })


def port_number(value):
    number = int(value)
    if not 0 <= number <= 65535:
        raise argparse.ArgumentTypeError("Use 0 (automatic) or a port from 1 through 65535.")
    return number


def interrupted(*_):
    raise KeyboardInterrupt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--redis-server", default=os.getenv("PROCEDURE_DEMO_REDIS_SERVER"),
        help="Explicit executable path (or PROCEDURE_DEMO_REDIS_SERVER); never an existing endpoint.",
    )
    parser.add_argument("--port", type=port_number, default=8765)
    parser.add_argument("--redis-port", type=port_number, default=0)
    args = parser.parse_args(argv)
    if not args.redis_server:
        parser.error("--redis-server or PROCEDURE_DEMO_REDIS_SERVER is required")
    previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        with Demo(args.redis_server, port=args.port, redis_port=args.redis_port) as demo:
            asyncio.run(demo.serve())
    except KeyboardInterrupt:
        return 0
    except (DemoError, CorpusInvalid, OSError) as exc:
        print(json.dumps({"error": "local_demo_failed", "message": str(exc)}), file=sys.stderr)
        return 1
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return 0


if __name__ == "__main__":
    sys.exit(main())
