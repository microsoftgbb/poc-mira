"""Offline wire tests against the installed framework/OpenAI SDK, never live models."""

import asyncio
import importlib
import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from model_gateway import ModelGatewayConfig, responses_gateway_client
from router_tracing import (
    RouterTraceMiddleware, RouterTracing, TracingConfig, TracingInvalid,
    install_router_tracing, model_http_client, traced_tool,
)

PROJECT = "https://foundry.example/api/projects/waypoint-project"
BASE_URL = "https://example-gateway.azure-api.net/default/models/openai/v1"
MODEL = "gpt-5-mini"
KEY = "private-fixture-gateway-key"
PRIVATE = "private-fixture-prompt-and-tool-output"
ANSWER = "safe fixture answer"
TRACE_ID = "1234567890abcdef1234567890abcdef"
PARENT = "00-" + TRACE_ID + "-1234567890abcdef-01"


def config():
    return ModelGatewayConfig.from_environment(PROJECT, {
        "FOUNDRY_MODEL_GATEWAY_BASE_URL": BASE_URL,
        "FOUNDRY_MODEL_GATEWAY_API_KEY": KEY,
    })


class ResponsesGatewayTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from agent_framework.observability import disable_instrumentation
        from openai import DefaultAsyncHttpxClient
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

        disable_instrumentation()
        self.exporter = InMemorySpanExporter()
        self.telemetry = RouterTracing(
            TracingConfig("http://collector:4318/v1/traces", response_header=True),
            exporter=self.exporter,
        )
        self.addCleanup(self.telemetry.shutdown)
        # Patch only the OpenAI subclass, not the HTTP library shared by ASGI clients.
        self.base = DefaultAsyncHttpxClient
        self.wire = importlib.import_module(self.base.__mro__[1].__module__.split(".")[0])
        self.requests = []
        self.enterContext(patch.dict(os.environ, {
            "OPENAI_API_KEY": "private-ambient-openai-key",
            "OPENAI_BASE_URL": "https://unintended.example/v1",
            "OPENAI_ORG_ID": "private-ambient-org",
            "OPENAI_PROJECT_ID": "private-ambient-project",
            "AZURE_OPENAI_API_KEY": "private-ambient-azure-key",
            "AZURE_OPENAI_ENDPOINT": "https://unintended.openai.azure.com",
            "AZURE_OPENAI_API_VERSION": "wrong-version",
            "HTTPS_PROXY": "http://unintended-proxy:1234",
        }))

    def spans(self):
        self.assertTrue(self.telemetry.provider.force_flush(timeout_millis=3000))
        return self.exporter.get_finished_spans()

    def model_response(self, request, *, tool_call=False):
        body = json.loads(request.content)
        data = {
            "id": "resp_fixture", "object": "response", "created_at": 1,
            "status": "completed", "model": MODEL,
            "output": [{
                "id": "msg_fixture", "type": "message", "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "text": ANSWER, "annotations": []}],
            }],
            "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
        }
        events = [{
            "type": "response.output_text.delta", "sequence_number": 1,
            "item_id": "msg_fixture", "output_index": 0, "content_index": 0, "delta": ANSWER,
        }]
        if tool_call:
            item = {
                "type": "function_call", "id": "fc_fixture", "call_id": "call_fixture",
                "name": "ask_workiq", "arguments": "", "status": "completed",
            }
            arguments = json.dumps({"question": PRIVATE})
            data["output"] = [{**item, "arguments": arguments}]
            events = [
                {"type": "response.output_item.added", "sequence_number": 1,
                 "output_index": 0, "item": item},
                {"type": "response.function_call_arguments.delta", "sequence_number": 2,
                 "output_index": 0, "item_id": "fc_fixture", "delta": arguments},
            ]
        if not body.get("stream"):
            return self.wire.Response(200, request=request, json=data)
        events.append({
            "type": "response.completed", "sequence_number": len(events) + 1, "response": data,
        })
        return self.wire.Response(
            200, request=request, headers={"content-type": "text/event-stream"},
            content="".join("data: " + json.dumps(event) + "\n\n" for event in events).encode(),
        )

    def assert_model_request(self, request, *, traced):
        self.assertEqual(request.method, "POST")
        self.assertEqual(str(request.url), BASE_URL + "/responses")
        self.assertEqual(json.loads(request.content)["model"], MODEL)
        self.assertEqual(request.headers["api-key"], KEY)
        for header in (
            "authorization", "ocp-apim-subscription-key", "openai-organization",
            "openai-project", "baggage", "tracestate",
        ):
            self.assertNotIn(header, request.headers)
        self.assertEqual("traceparent" in request.headers, traced)
        self.assertNotIn("private-ambient", repr(dict(request.headers)))

    async def test_real_responses_sdk_streaming_and_nonstreaming_with_tracing_on_and_off(self):
        for stream in (False, True):
            for enabled in (False, True):
                with self.subTest(stream=stream, tracing=enabled):
                    client = responses_gateway_client(
                        config(), MODEL, self.telemetry if enabled else None,
                    )
                    self.assertEqual(client.client.max_retries, 0)
                    self.assertEqual(client.client.timeout.connect, 5)
                    self.assertEqual(client.client.timeout.read, 60)
                    self.assertFalse(client.client._client.trust_env)
                    self.assertNotIn(KEY, str(client.to_dict()))
                    sent = []

                    async def send(http_client, request, **kwargs):
                        self.assertFalse(kwargs["follow_redirects"])
                        sent.append(request)
                        self.assertLessEqual(len(sent), 1)
                        return self.model_response(request)

                    try:
                        with patch.object(self.base, "send", send):
                            response = await client.client.responses.create(
                                model=MODEL, input=PRIVATE, stream=stream, store=False,
                            )
                            if stream:
                                async with response:
                                    events = [event async for event in response]
                                self.assertEqual(events[-1].type, "response.completed")
                            else:
                                self.assertEqual(response.output_text, ANSWER)
                        self.assertEqual(len(sent), 1)
                        self.assert_model_request(sent[0], traced=enabled)
                    finally:
                        await client.client.close()
        spans = self.spans()
        self.assertEqual(len(spans), 2)
        self.assertTrue(all(s.name == "router.model.request" for s in spans))
        for span in spans:
            self.assertEqual(dict(span.attributes), {"http.response.status_code": 200})
            self.assertEqual(span.events, ())
            self.assertNotIn(PRIVATE, repr(span))
            self.assertNotIn(KEY, repr(span))

    async def run_tool_loop(self, *, stream, host=False):
        from agent_framework import Agent, tool
        from agent_framework.observability import OBSERVABILITY_SETTINGS
        from opentelemetry import baggage

        client = responses_gateway_client(config(), MODEL, self.telemetry)
        called = []

        @tool(name="ask_workiq", description="Offline tool fixture")
        @traced_tool(self.telemetry, "ask_workiq")
        def ask_workiq(question: str) -> str:
            called.append(question)
            return PRIVATE

        agent = Agent(
            client=client, instructions="Call the tool then relay its result.", tools=[ask_workiq],
            default_options={"store": False, "reasoning": {"effort": "minimal"}},
        )
        async def send(http_client, request, **kwargs):
            self.assertEqual(baggage.get_all(), {})
            self.assertFalse(kwargs["follow_redirects"])
            self.requests.append(request)
            self.assertLessEqual(len(self.requests), 2, "Tool loop must stop after synthesis")
            return self.model_response(request, tool_call=len(self.requests) == 1)

        async def app(scope, receive, send):
            if stream:
                result = "".join([update.text async for update in agent.run(PRIVATE, stream=True)])
            else:
                result = (await agent.run(PRIVATE)).text
            self.assertEqual(result, ANSWER)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": ANSWER.encode()})

        try:
            with patch.object(self.base, "send", send):
                if host:
                    from agent_framework_foundry_hosting import ResponsesHostServer
                    from azure.ai.agentserver.responses import InMemoryResponseProvider
                    from procedure_http import install_procedure_retrieval

                    server = ResponsesHostServer(
                        agent, store=InMemoryResponseProvider(), configure_observability=None,
                    )
                    install_procedure_retrieval(server, None, telemetry=self.telemetry)
                    install_router_tracing(server, self.telemetry)
                    # Share OpenAI's underlying library to exercise the production layout.
                    async with self.wire.AsyncClient(
                        transport=self.wire.ASGITransport(app=server), base_url="http://router",
                    ) as http:
                        response = await http.post(
                            "/responses", json={"input": PRIVATE, "stream": stream},
                            headers={"traceparent": PARENT, "baggage": "private=" + PRIVATE},
                        )
                    self.assertEqual(response.status_code, 200, response.text)
                    self.assertIn(ANSWER, response.text)
                    self.assertNotIn(KEY, response.text)
                    self.assertEqual(response.headers["x-mira-trace-id"], TRACE_ID)
                else:
                    async def receive():
                        return {"type": "http.request", "body": b"", "more_body": False}
                    async def output(message):
                        pass
                    await RouterTraceMiddleware(app, telemetry=self.telemetry)({
                        "type": "http", "path": "/responses", "method": "POST",
                        "headers": [(b"traceparent", PARENT.encode()),
                                    (b"baggage", PRIVATE.encode())],
                    }, receive, output)
            self.assertEqual(called, [PRIVATE])
            self.assertEqual(len(self.requests), 2)
            for request in self.requests:
                self.assert_model_request(request, traced=True)
                body = json.loads(request.content)
                self.assertFalse(body["store"])
                self.assertEqual(body["reasoning"], {"effort": "minimal"})
                if not host:
                    self.assertEqual(body["stream"], stream)
            second = json.loads(self.requests[1].content)
            self.assertTrue(any(
                item.get("type") == "function_call_output" and item.get("output") == PRIVATE
                for item in second["input"]
            ))
            spans = self.spans()
            self.assertEqual(len(spans), 4)
            root = next(s for s in spans if s.name == "POST /responses")
            models = [s for s in spans if s.name == "router.model.request"]
            self.assertEqual(len(models), 2)
            self.assertEqual(root.parent.span_id, int("1234567890abcdef", 16))
            for span in spans:
                self.assertEqual(span.context.trace_id, int(TRACE_ID, 16))
                if span is not root:
                    self.assertEqual(span.parent.span_id, root.context.span_id)
                self.assertEqual(span.events, ())
                self.assertEqual(span.links, ())
                self.assertIsNone(span.status.description)
                self.assertNotIn(KEY, repr(dict(span.attributes)))
                self.assertNotIn(PRIVATE, repr(dict(span.attributes)))
            self.assertEqual(
                [r.headers["traceparent"].split("-")[2] for r in self.requests],
                [format(s.context.span_id, "016x") for s in models],
            )
            self.assertFalse(OBSERVABILITY_SETTINGS.enable_instrumentation)
            self.assertFalse(OBSERVABILITY_SETTINGS.enable_sensitive_data)
        finally:
            await client.client.close()

    async def test_framework_nonstreaming_tool_loop(self):
        await self.run_tool_loop(stream=False)

    async def test_framework_streaming_tool_loop(self):
        await self.run_tool_loop(stream=True)

    async def test_host_nonstreaming_response_and_tool_loop(self):
        await self.run_tool_loop(stream=False, host=True)

    async def test_host_streaming_response_and_tool_loop(self):
        await self.run_tool_loop(stream=True, host=True)

    async def test_destination_guard_and_disabled_tracing_do_not_leak_key_or_context(self):
        for telemetry in (None, self.telemetry):
            client = model_http_client(BASE_URL, telemetry, api_key=KEY)
            try:
                with patch.object(self.base, "send") as send:
                    for method, url in (
                        ("POST", "https://other.azure-api.net/default/models/openai/v1/responses"),
                        ("POST", BASE_URL.replace("https:", "http:") + "/responses"),
                        ("POST", BASE_URL + "/chat/completions"),
                        ("POST", BASE_URL + "/responses?api-version=wrong"),
                        ("GET", BASE_URL + "/responses"),
                        ("DELETE", BASE_URL + "/responses/resp_fixture"),
                    ):
                        with self.assertRaises(TracingInvalid):
                            await client.send(self.wire.Request(method, url))
                    send.assert_not_called()

                async def send(http_client, request, **kwargs):
                    self.assertNotIn("baggage", request.headers)
                    self.assertNotIn("tracestate", request.headers)
                    if telemetry is None:
                        self.assertNotIn("traceparent", request.headers)
                    self.assertEqual(request.headers["api-key"], KEY)
                    self.assertNotIn("authorization", request.headers)
                    return self.wire.Response(200, request=request)

                with patch.object(self.base, "send", send):
                    await client.send(self.wire.Request("POST", BASE_URL + "/responses", headers={
                        "authorization": "Bearer stale", "api-key": "stale",
                        "baggage": PRIVATE, "tracestate": PRIVATE, "traceparent": PARENT,
                    }))
            finally:
                await client.aclose()

    async def test_errors_redirects_and_cancellation_are_bounded_and_content_free(self):
        from openai import APIConnectionError, APIStatusError
        from opentelemetry.trace import StatusCode

        for failure in (302, 401, 429, 500, "network", "cancel"):
            with self.subTest(failure=failure):
                client = responses_gateway_client(config(), MODEL, self.telemetry)
                requests = []

                async def send(http_client, request, **kwargs):
                    requests.append(request)
                    self.assertFalse(kwargs["follow_redirects"])
                    if failure == "network":
                        raise self.wire.ConnectError(PRIVATE, request=request)
                    if failure == "cancel":
                        raise asyncio.CancelledError(PRIVATE)
                    return self.wire.Response(
                        failure, request=request,
                        headers={"location": "https://unintended.example/" + PRIVATE},
                        json={"error": {"message": PRIVATE}},
                    )

                try:
                    error = (
                        asyncio.CancelledError if failure == "cancel"
                        else APIConnectionError if failure == "network" else APIStatusError
                    )
                    with patch.object(self.base, "send", send), self.assertRaises(error):
                        await client.client.responses.create(model=MODEL, input=PRIVATE)
                    self.assertEqual(len(requests), 1)
                    self.assert_model_request(requests[0], traced=True)
                finally:
                    await client.client.close()
        spans = self.spans()
        self.assertEqual(len(spans), 6)
        for span in spans:
            if span.attributes.get("http.response.status_code") != 302:
                self.assertEqual(span.status.status_code, StatusCode.ERROR)
            self.assertIsNone(span.status.description)
            self.assertEqual(span.events, ())
            self.assertNotIn(PRIVATE, repr(dict(span.attributes)))
            self.assertNotIn(KEY, repr(dict(span.attributes)))
