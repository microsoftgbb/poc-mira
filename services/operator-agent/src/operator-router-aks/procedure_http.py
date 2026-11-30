"""Intercept only the gateway's stateless, non-streaming Responses request shape."""

import asyncio
import json
from uuid import uuid4

from procedure_corpus import NOTICE, CorpusInvalid, read_json_bytes
from procedure_retrieval import MAX_QUESTION_CHARS, ProcedureRetriever
from router_tracing import operation, response_status

MAX_BODY_BYTES = 16_384
MAX_QUERY_BYTES = 2_000


async def _send_response(send, status, response):
    encoded = json.dumps(response, ensure_ascii=False).encode()
    await send({
        "type": "http.response.start",
        "status": status,
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(encoded)).encode()),
            (b"cache-control", b"no-store"),
        ],
    })
    await send({"type": "http.response.body", "body": encoded})


async def _error(send, status, message):
    await _send_response(send, status, {
        "id": f"procedure_{uuid4().hex}",
        "retrieval_source": "curated_procedures",
        "output_text": f"{NOTICE}\n\n{message} No other source was queried.",
        "retrieval": {
            "status": "unavailable" if status == 503 else "invalid_request",
            "evidence": [],
        },
    })


class ProcedureMiddleware:
    def __init__(self, app, *, retriever: ProcedureRetriever | None, telemetry=None) -> None:
        self.app = app
        self.retriever = retriever
        self.telemetry = telemetry

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "lifespan" and hasattr(self.retriever, "start"):
            async def lifecycle_receive():
                message = await receive()
                if message["type"] == "lifespan.startup":
                    self.retriever.start()
                return message

            async def lifecycle_send(message):
                if message["type"] in ("lifespan.shutdown.complete", "lifespan.startup.failed"):
                    await asyncio.to_thread(self.retriever.stop)
                await send(message)

            try:
                await self.app(scope, lifecycle_receive, lifecycle_send)
            finally:
                await asyncio.to_thread(self.retriever.stop)
            return
        if scope["type"] == "http" and scope.get("path") == "/procedures/status":
            if scope.get("method") != "GET":
                await _error(send, 405, "The procedure status endpoint requires GET.")
                return
            if hasattr(self.retriever, "status"):
                status = self.retriever.status()
            else:
                status = {
                    "backend": "bundled" if self.retriever else "disabled",
                    "status": "configured" if self.retriever else "unavailable",
                }
            await _send_response(send, 503 if status["status"] == "unavailable" else 200, status)
            return
        dedicated = scope.get("path") == "/procedures/responses"
        if scope["type"] != "http" or scope.get("path") not in (
            "/responses", "/procedures/responses",
        ):
            await self.app(scope, receive, send)
            return
        if scope.get("method") != "POST":
            if dedicated:
                await _error(send, 405, "The curated procedure endpoint requires POST.")
            else:
                await self.app(scope, receive, send)
            return
        if not dedicated and self.retriever is None:
            await self.app(scope, receive, send)
            return
        headers = dict(scope.get("headers", []))
        if (
            headers.get(b"content-type", b"").lower().split(b";", 1)[0].strip()
            != b"application/json"
            or headers.get(b"content-encoding", b"identity") != b"identity"
        ):
            if dedicated:
                await _error(send, 415, "Procedure requests require uncompressed application/json.")
            else:
                await self.app(scope, receive, send)
            return

        messages, body, consumed = [], bytearray(), False

        async def replay():
            if messages:
                return messages.pop(0)
            return await receive()

        while not consumed and len(body) <= MAX_BODY_BYTES:
            message = await receive()
            messages.append(message)
            if message["type"] != "http.request":
                break
            chunk = message.get("body", b"")
            if len(body) + len(chunk) > MAX_BODY_BYTES:
                if dedicated:
                    await _error(send, 413, "Procedure request body exceeds the 16384-byte limit.")
                else:
                    await self.app(scope, replay, send)
                return
            body.extend(chunk)
            consumed = not message.get("more_body", False)

        if not consumed:
            if not dedicated:
                await self.app(scope, replay, send)
            return
        try:
            payload = read_json_bytes(bytes(body))
        except CorpusInvalid:
            if dedicated:
                await _error(send, 400, "Procedure request must be an unambiguous JSON object.")
            else:
                await self.app(scope, replay, send)
            return
        if dedicated:
            question = payload.get("input")
            if (
                set(payload) != {"input", "retrieval_source"}
                or payload.get("retrieval_source") != "curated_procedures"
                or not isinstance(question, str)
                or not question.strip()
                or len(question) > MAX_QUESTION_CHARS
                or any(ord(char) < 32 for char in question)
                or any(0xD800 <= ord(char) <= 0xDFFF for char in question)
                or len(question.encode("utf-8")) > MAX_QUERY_BYTES
            ):
                await _error(send, 400, "Invalid curated-procedures source selection or query.")
                return
            if self.retriever is None:
                await _error(send, 503, "The selected curated procedure authority is disabled.")
                return
            with operation(self.telemetry, "router.procedure.retrieve") as span:
                status, response = self.retriever.query_response(question)
                response_status(span, status)
            await _send_response(send, status, response)
            return
        # Never interpret history, tools, instructions, metadata or streaming as
        # a standalone procedure question. Preserve their existing route exactly.
        if self.retriever is not None and set(payload) == {"input"}:
            topic = self.retriever.topic_for(payload["input"])
            if topic is not None:
                with operation(self.telemetry, "router.procedure.retrieve") as span:
                    status, response = self.retriever.response(topic)
                    response_status(span, status)
                await _send_response(send, status, response)
                return
        await self.app(scope, replay, send)


def install_procedure_retrieval(server, config, *, telemetry=None) -> None:
    """Attach inside the existing host/network boundary, ahead of model routing."""
    retriever = None
    if config is not None:
        if config.source_mode == "redis":
            from procedure_distribution import DistributedRetriever
            from procedure_redis import RedisConfig
            retriever = DistributedRetriever(config, RedisConfig.from_environment())
        else:
            retriever = ProcedureRetriever(config)
    server.add_middleware(
        ProcedureMiddleware,
        retriever=retriever,
        **({"telemetry": telemetry} if telemetry is not None else {}),
    )
