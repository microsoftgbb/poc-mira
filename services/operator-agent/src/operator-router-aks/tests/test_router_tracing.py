import asyncio
import importlib
import json
import logging
import os
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from router_tracing import (
    RouterTraceMiddleware, RouterTracing, TracingConfig, TracingInvalid,
    install_router_tracing, operation, traced_project_client, traced_tool,
)

TRACE_ID = "1234567890abcdef1234567890abcdef"
PARENT_ID = "1234567890abcdef"
PARENT = f"00-{TRACE_ID}-{PARENT_ID}-01"
PRIVATE = "PRIVATE-message-credential-m365-result"
ENDPOINT = "https://gateway.example/native/api/projects/test-project"


class TracingConfigTests(unittest.TestCase):
    def test_other_signal_exporters_are_disabled_or_rejected(self):
        config = TracingConfig.from_environment({
            "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
            "OTEL_LOGS_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none",
        })
        self.assertIsNotNone(config)
        for signal in ("OTEL_LOGS_EXPORTER", "OTEL_METRICS_EXPORTER"):
            with self.subTest(signal=signal), self.assertRaises(TracingInvalid):
                TracingConfig.from_environment({
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
                    signal: "otlp",
                })

    def test_https_supports_standard_ca_and_bearer_header_environment(self):
        with patch("router_tracing.ssl.create_default_context") as tls:
            config = TracingConfig.from_environment({
                "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
                "OTEL_EXPORTER_OTLP_CERTIFICATE": "/var/run/mira-telemetry/ca.crt",
                "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20" + PRIVATE,
            })
        tls.assert_called_once_with(cafile="/var/run/mira-telemetry/ca.crt")
        self.assertEqual(config.exporter_headers, {"authorization": "Bearer " + PRIVATE})
        self.assertNotIn(PRIVATE, repr(config))

    def test_missing_or_invalid_ca_fails_without_disclosing_paths(self):
        with patch("router_tracing.ssl.create_default_context", side_effect=OSError(PRIVATE)):
            with self.assertRaises(TracingInvalid) as error:
                TracingConfig.from_environment({
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
                    "OTEL_EXPORTER_OTLP_CERTIFICATE": PRIVATE,
                })
        self.assertNotIn(PRIVATE, str(error.exception))

    def test_ca_and_bearer_cannot_be_configured_on_plaintext_export(self):
        for setting, value in (
            ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/var/run/mira-telemetry/ca.crt"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer " + PRIVATE),
        ):
            with self.subTest(setting=setting), self.assertRaises(TracingInvalid):
                TracingConfig.from_environment({
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318",
                    setting: value,
                })

    def test_malformed_headers_fail_with_redacted_sdk_parser_logs(self):
        with self.assertLogs("opentelemetry.util.re", logging.WARNING) as logs:
            with self.assertRaises(TracingInvalid) as error:
                TracingConfig.from_environment({
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
                    "OTEL_EXPORTER_OTLP_HEADERS": PRIVATE,
                })
        self.assertNotIn(PRIVATE, str(error.exception))
        self.assertNotIn(PRIVATE, repr(logs.output))

    def test_header_injection_duplicates_and_transport_overrides_are_rejected(self):
        for header in (
            "Authorization=Bearer%0d%0a" + PRIVATE,
            "Authorization=Bearer " + PRIVATE + ",authorization=duplicate",
            "Host=other.example", "Content-Length=0", "",
            "Authorization=Bearer " + PRIVATE + ",",
        ):
            with self.subTest(header_length=len(header)), self.assertRaises(TracingInvalid):
                TracingConfig.from_environment({
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
                    "OTEL_EXPORTER_OTLP_HEADERS": header,
                })

    def test_default_off_without_endpoint_and_sdk_disabled(self):
        self.assertIsNone(TracingConfig.from_environment({}))
        self.assertIsNone(TracingConfig.from_environment({
            "OTEL_SDK_DISABLED": "true", "OTEL_EXPORTER_OTLP_ENDPOINT": "bad",
        }))

    def test_standard_base_endpoint_and_service(self):
        config = TracingConfig.from_environment({
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://privatecollector:4318",
            "OTEL_SERVICE_NAME": "operator-router",
        })
        self.assertEqual(config.endpoint, "http://privatecollector:4318/v1/traces")
        self.assertFalse(config.response_header)

    def test_bad_configuration_is_visible_and_redacted(self):
        for endpoint in (
            "", " ", "file:///etc/passwd", "http://user:secret@collector",
            "http://collector?secret=" + PRIVATE, "http://collector#" + PRIVATE,
            "http://collector:0", "http://collector:65536", "http://bad_host",
            "http://collector/../x", "http://collector/%2f", "http://collector\n",
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(TracingInvalid) as error:
                TracingConfig.from_environment({"OTEL_EXPORTER_OTLP_ENDPOINT": endpoint})
            self.assertNotIn(PRIVATE, str(error.exception))

    def test_unsupported_and_unbounded_configuration_fails(self):
        for key, value in (
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://other.example"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "secret=" + PRIVATE),
            ("OTEL_SERVICE_NAME", PRIVATE + "/not-a-service"),
            ("OTEL_TRACES_SAMPLER", "always_on"),
            ("OTEL_TRACES_SAMPLER_ARG", "nan"),
            ("OTEL_TRACES_SAMPLER_ARG", "1.1"),
            ("OTEL_PROPAGATORS", "tracecontext,baggage"),
            ("MIRA_TRACE_RESPONSE_HEADER", "yes"),
            ("OTEL_SDK_DISABLED", "maybe"),
        ):
            with self.subTest(key=key), self.assertRaises(TracingInvalid):
                TracingConfig.from_environment({
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318", key: value,
                })


class TracingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
        self.exporter = InMemorySpanExporter()
        self.telemetry = RouterTracing(
            TracingConfig("http://collector:4318/v1/traces", response_header=True),
            exporter=self.exporter,
        )
        self.addCleanup(self.telemetry.shutdown)

    def spans(self):
        self.assertTrue(self.telemetry.provider.force_flush(timeout_millis=3000))
        return self.exporter.get_finished_spans()

    async def request(self, app, *, path="/responses", parent=PARENT, method="POST", extra=()):
        messages = []
        scope = {
            "type": "http", "path": path, "method": method,
            "headers": [(b"traceparent", parent.encode()), *extra],
            "query_string": PRIVATE.encode(),
        }
        async def receive():
            return {"type": "http.request", "body": PRIVATE.encode(), "more_body": False}
        async def send(message):
            messages.append(message)
        await app(scope, receive, send)
        return messages

    async def test_inbound_parent_nested_tool_privacy_and_response_header(self):
        from opentelemetry import baggage, trace
        async def app(scope, receive, send):
            self.assertEqual(baggage.get_all(), {})
            @traced_tool(self.telemetry, "ask_workiq")
            def tool(question):
                return PRIVATE
            self.assertEqual(await asyncio.to_thread(tool, PRIVATE), PRIVATE)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": PRIVATE.encode()})
        output = await self.request(RouterTraceMiddleware(app, telemetry=self.telemetry), extra=(
            (b"baggage", b"secret=" + PRIVATE.encode()),
            (b"authorization", PRIVATE.encode()), (b"x-request-id", PRIVATE.encode()),
        ))
        spans = self.spans()
        root = next(s for s in spans if s.name == "POST /responses")
        child = next(s for s in spans if s.name == "router.tool.ask_workiq")
        self.assertEqual(root.context.trace_id, int(TRACE_ID, 16))
        self.assertEqual(root.parent.span_id, int(PARENT_ID, 16))
        self.assertTrue(root.parent.is_remote)
        self.assertEqual(child.parent.span_id, root.context.span_id)
        self.assertIn((b"x-mira-trace-id", TRACE_ID.encode()), output[0]["headers"])
        self.assertFalse(trace.get_current_span().get_span_context().is_valid)
        self.assertNotIn(PRIVATE, repr(spans))
        for span in spans:
            self.assertEqual(span.events, ())
            self.assertIsNone(span.status.description)
            self.assertNotIn(PRIVATE, repr(dict(span.attributes)))
            self.assertEqual(dict(span.resource.attributes), {
                "service.name": "operator-router", "service.namespace": "mira",
            })

    async def test_invalid_parent_starts_fresh_root_without_ambient_context(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
        for parent in ("invalid", "00-" + "0" * 32 + "-" + PARENT_ID + "-01"):
            with operation(self.telemetry, "ambient"):
                await self.request(RouterTraceMiddleware(app, telemetry=self.telemetry), parent=parent)
        roots = [s for s in self.spans() if s.name == "POST /responses"]
        self.assertEqual(len(roots), 2)
        self.assertTrue(all(s.parent is None for s in roots))
        self.assertNotEqual(roots[0].context.trace_id, roots[1].context.trace_id)

    async def test_duplicate_traceparents_are_not_trusted(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
        await self.request(RouterTraceMiddleware(app, telemetry=self.telemetry), extra=(
            (b"traceparent", PARENT.encode()),
        ))
        self.assertIsNone(self.spans()[0].parent)

    async def test_unsampled_parent_is_respected(self):
        async def app(scope, receive, send):
            with operation(self.telemetry, "router.procedure.retrieve"):
                await send({"type": "http.response.start", "status": 200, "headers": []})
        await self.request(
            RouterTraceMiddleware(app, telemetry=self.telemetry), parent=PARENT[:-2] + "00",
        )
        self.assertEqual(self.spans(), ())

    async def test_failure_and_cancellation_never_record_exception_or_private_url(self):
        from opentelemetry.trace import StatusCode
        for exception in (RuntimeError(PRIVATE), asyncio.CancelledError(PRIVATE)):
            async def app(scope, receive, send):
                raise exception
            with self.assertRaises(type(exception)):
                await self.request(RouterTraceMiddleware(app, telemetry=self.telemetry))
        for span in self.spans():
            self.assertEqual(span.status.status_code, StatusCode.ERROR)
            self.assertIsNone(span.status.description)
            self.assertEqual(span.events, ())

    async def test_export_allowlist_blocks_sdk_mutation_of_active_span(self):
        from opentelemetry.trace import StatusCode
        with operation(self.telemetry, "router.tool.ask_workiq") as span:
            span.set_attribute("gen_ai.input.messages", PRIVATE)
            span.set_attribute("http.request.method", PRIVATE)
            span.set_attribute("http.route", PRIVATE)
            span.set_attribute("url.full", "https://private.example/" + PRIVATE)
            span.set_status(StatusCode.ERROR, PRIVATE)
            span.record_exception(RuntimeError(PRIVATE))
        snapshot = self.spans()[0]
        self.assertEqual(dict(snapshot.attributes), {})
        self.assertEqual(snapshot.status.status_code, StatusCode.ERROR)
        self.assertIsNone(snapshot.status.description)
        self.assertEqual(snapshot.events, ())
        self.assertEqual(snapshot.links, ())

    async def test_source_strips_injected_links_and_all_tracestate(self):
        from opentelemetry.sdk.trace import ReadableSpan
        from opentelemetry.trace import Link, SpanContext, TraceFlags, TraceState
        from router_tracing import _safe_snapshot

        context = SpanContext(
            int(TRACE_ID, 16), 123, False, TraceFlags(1),
            TraceState([("private", PRIVATE)]),
        )
        parent = SpanContext(
            int(TRACE_ID, 16), int(PARENT_ID, 16), True, TraceFlags(1),
            TraceState([("private", PRIVATE)]),
        )
        original = ReadableSpan(
            "router.model.request", context=context, parent=parent, attributes={},
            links=[Link(parent, attributes={"private": PRIVATE})],
        )
        self.assertEqual(len(original.links), 1)
        snapshot = _safe_snapshot(original, self.telemetry.provider.resource)
        # Router emits no links; it does not depend on Collector link sanitization.
        self.assertEqual(snapshot.links, ())
        self.assertEqual(snapshot.context.trace_state.to_header(), "")
        self.assertEqual(snapshot.parent.trace_state.to_header(), "")
        for before, after in ((context, snapshot.context), (parent, snapshot.parent)):
            self.assertEqual(after.trace_id, before.trace_id)
            self.assertEqual(after.span_id, before.span_id)
            self.assertEqual(after.trace_flags, before.trace_flags)

    async def test_default_off_and_unknown_paths_are_pass_through(self):
        async def app(scope, receive, send):
            self.assertEqual((await receive())["body"], PRIVATE.encode())
            await send({"type": "http.response.start", "status": 200, "headers": []})
        for middleware, path in (
            (RouterTraceMiddleware(app, telemetry=None), "/responses"),
            (RouterTraceMiddleware(app, telemetry=self.telemetry), "/" + PRIVATE),
        ):
            result = await self.request(middleware, path=path)
            self.assertEqual(result[0]["headers"], [])
        self.assertEqual(self.spans(), ())

    async def test_concurrent_requests_do_not_share_context(self):
        async def app(scope, receive, send):
            await asyncio.sleep(0)
            with operation(self.telemetry, "router.procedure.retrieve"):
                await asyncio.sleep(0)
                await send({"type": "http.response.start", "status": 200, "headers": []})
        middleware = RouterTraceMiddleware(app, telemetry=self.telemetry)
        second = PARENT.replace(TRACE_ID, "abcdef1234567890abcdef1234567890")
        await asyncio.gather(self.request(middleware), self.request(middleware, parent=second))
        roots = {s.context.trace_id: s for s in self.spans() if s.name == "POST /responses"}
        self.assertEqual(len(roots), 2)
        for child in [s for s in self.spans() if s.name == "router.procedure.retrieve"]:
            self.assertEqual(child.parent.span_id, roots[child.context.trace_id].context.span_id)

    async def test_procedure_route_records_no_query_or_source_payload(self):
        from procedure_http import ProcedureMiddleware
        retriever = Mock()
        retriever.query_response.return_value = (503, {"output_text": PRIVATE})
        fallback = Mock(side_effect=AssertionError("must not change source authority"))
        app = RouterTraceMiddleware(
            ProcedureMiddleware(fallback, retriever=retriever, telemetry=self.telemetry),
            telemetry=self.telemetry,
        )
        messages = []
        async def receive():
            return {"type": "http.request", "body": json.dumps({
                "input": PRIVATE, "retrieval_source": "curated_procedures",
            }).encode()}
        async def send(message):
            messages.append(message)
        await app({
            "type": "http", "path": "/procedures/responses", "method": "POST",
            "headers": [(b"content-type", b"application/json"), (b"traceparent", PARENT.encode())],
        }, receive, send)
        self.assertEqual(messages[0]["status"], 503)
        spans = self.spans()
        self.assertEqual({s.name for s in spans}, {
            "POST /procedures/responses", "router.procedure.retrieve",
        })
        self.assertTrue(all(PRIVATE not in repr(dict(s.attributes)) for s in spans))

    async def test_real_host_parent_and_actual_model_request_reaches_gateway(self):
        from agent_framework import Agent, tool
        from agent_framework.foundry import FoundryChatClient
        from agent_framework.observability import disable_instrumentation
        from agent_framework_foundry_hosting import ResponsesHostServer
        from azure.ai.agentserver.responses import InMemoryResponseProvider
        from azure.core.credentials import AccessToken
        from openai import DefaultAsyncHttpxClient
        from opentelemetry import baggage, trace
        from procedure_http import install_procedure_retrieval

        self.enterContext(patch.dict(os.environ, {
            "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector.invalid:4318",
            "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer collector-only-fixture",
            "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT": "true",
            "APPLICATIONINSIGHTS_CONNECTION_STRING": "must-not-activate-host-export",
            "OTEL_LOGS_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none",
        }))
        implicit_setup = self.enterContext(patch(
            "azure.ai.agentserver.core._tracing._configure_tracing",
            side_effect=AssertionError("Hosting SDK must not configure implicit telemetry"),
        ))
        disable_instrumentation()
        class OfflineCredential:
            def __init__(self):
                self.scopes = []

            async def get_token(self, *scopes, **kwargs):
                self.scopes.append(scopes)
                return AccessToken(PRIVATE, int(time.time()) + 3600)

            async def close(self):
                pass

        credential = OfflineCredential()
        project = traced_project_client(ENDPOINT, credential, self.telemetry)
        client = FoundryChatClient(
            project_client=project, model="test-model", default_headers={"api-key": PRIVATE},
        )
        tool_questions = []

        @tool(name="ask_workiq", description="Offline test tool")
        @traced_tool(self.telemetry, "ask_workiq")
        def ask_workiq(question: str) -> str:
            tool_questions.append(question)
            return PRIVATE

        agent = Agent(
            client=client, instructions=PRIVATE, tools=[ask_workiq],
            default_options={"store": False},
        )
        root_handlers = tuple(logging.getLogger().handlers)
        server = ResponsesHostServer(
            agent, store=InMemoryResponseProvider(), configure_observability=None,
        )
        install_procedure_retrieval(server, None, telemetry=self.telemetry)
        before = list(server.user_middleware)
        install_router_tracing(server, self.telemetry)
        self.assertEqual(len(server.user_middleware), len(before))
        requests = []
        # Use the HTTP library actually used by the installed OpenAI SDK (httpx
        # in the live stack; newer resolver selections can use httpx2).
        # The mock must not intercept the test's own ASGI request to the router.
        base = DefaultAsyncHttpxClient
        wire = importlib.import_module(base.__mro__[1].__module__.split(".")[0])

        async def network_send(http_client, request, **kwargs):
            self.assertEqual(baggage.get_all(), {})
            requests.append(request)
            self.assertFalse(kwargs["follow_redirects"])
            response_data = {
                "id": "resp_fixture", "object": "response", "created_at": 1,
                "status": "completed", "model": "test-model",
                "output": [{
                    "id": "msg_fixture", "type": "message", "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": "safe fixture answer", "annotations": []}],
                }],
                "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
            }
            events = [
                {"type": "response.output_text.delta", "sequence_number": 1,
                 "item_id": "msg_fixture", "output_index": 0, "content_index": 0,
                 "delta": "safe fixture answer"},
                {"type": "response.completed", "sequence_number": 2, "response": response_data},
            ]
            if len(requests) == 1:
                item = {
                    "type": "function_call", "id": "fc_fixture", "call_id": "call_fixture",
                    "name": "ask_workiq", "arguments": "", "status": "completed",
                }
                response_data["output"] = [{**item, "arguments": json.dumps({"question": PRIVATE})}]
                events = [
                    {"type": "response.output_item.added", "sequence_number": 1,
                     "output_index": 0, "item": item},
                    {"type": "response.function_call_arguments.delta", "sequence_number": 2,
                     "output_index": 0, "item_id": "fc_fixture",
                     "delta": json.dumps({"question": PRIVATE})},
                    {"type": "response.completed", "sequence_number": 3, "response": response_data},
                ]
            return wire.Response(
                200, request=request, headers={"content-type": "text/event-stream"},
                content="".join("data: " + json.dumps(event) + "\n\n" for event in events).encode(),
            )

        try:
            with patch.object(base, "send", network_send):
                async with wire.AsyncClient(
                    transport=wire.ASGITransport(app=server), base_url="http://router",
                ) as http:
                    response = await http.post("/responses", json={"input": PRIVATE}, headers={
                        "traceparent": PARENT, "baggage": "secret=" + PRIVATE,
                        "x-request-id": PRIVATE,
                    })
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.headers["x-mira-trace-id"], TRACE_ID)
            self.assertEqual(len(requests), 2)
            self.assertEqual(tool_questions, [PRIVATE])
            request = requests[0]
            self.assertEqual(str(request.url), ENDPOINT + "/openai/v1/responses")
            self.assertEqual(request.headers["api-key"], PRIVATE)
            self.assertEqual(request.headers["authorization"], "Bearer " + PRIVATE)
            self.assertNotIn("baggage", request.headers)
            self.assertNotIn("tracestate", request.headers)
            self.assertNotIn("collector-only-fixture", repr(dict(request.headers)))
            implicit_setup.assert_not_called()
            self.assertEqual(tuple(logging.getLogger().handlers), root_handlers)
            from agent_framework.observability import OBSERVABILITY_SETTINGS
            self.assertFalse(OBSERVABILITY_SETTINGS.enable_instrumentation)
            self.assertFalse(OBSERVABILITY_SETTINGS.enable_sensitive_data)
            spans = self.spans()
            self.assertEqual({s.name for s in spans}, {
                "POST /responses", "router.model.request", "router.tool.ask_workiq",
            })
            root = next(s for s in spans if s.name == "POST /responses")
            model = next(s for s in spans if s.name == "router.model.request")
            self.assertEqual(model.parent.span_id, root.context.span_id)
            self.assertEqual(
                request.headers["traceparent"].split("-")[2],
                format(model.context.span_id, "016x"),
            )
            for span in spans:
                self.assertEqual(span.context.trace_id, int(TRACE_ID, 16))
                if span is not root:
                    self.assertEqual(span.parent.span_id, root.context.span_id)
                self.assertEqual(span.events, ())
                self.assertNotIn(PRIVATE, repr(dict(span.attributes)))
            self.assertIsInstance(trace.get_tracer_provider(), trace.ProxyTracerProvider)
            self.assertEqual(credential.scopes, [("https://ai.azure.com/.default",)])
        finally:
            await client.client.close()
            await project.close()


class ExportTests(unittest.TestCase):
    def test_export_failure_preserves_application_status_headers_and_body(self):
        from opentelemetry.sdk.trace.export import SpanExporter

        class FailingExporter(SpanExporter):
            def export(self, spans):
                raise RuntimeError(PRIVATE)

        runtime = RouterTracing(
            TracingConfig("https://collector.invalid/v1/traces"), exporter=FailingExporter(),
        )
        expected = [
            {"type": "http.response.start", "status": 503,
             "headers": [(b"content-type", b"application/json")]},
            {"type": "http.response.body", "body": PRIVATE.encode()},
        ]
        actual = []

        async def exercise():
            async def app(scope, receive, send):
                for message in expected:
                    await send(message)

            async def send(message):
                actual.append(message)

            async def receive():
                raise AssertionError("Tracing must not read request bodies")

            await RouterTraceMiddleware(app, telemetry=runtime)(
                {"type": "http", "path": "/responses", "method": "POST", "headers": []},
                receive, send,
            )

        try:
            with self.assertLogs("router_tracing", logging.WARNING) as logs:
                asyncio.run(exercise())
                self.assertTrue(runtime.provider.force_flush(timeout_millis=3000))
            self.assertEqual(actual, expected)
            self.assertNotIn(PRIVATE, repr(logs.output))
        finally:
            runtime.shutdown()

    def test_runtime_never_installs_log_bridge_or_uses_global_metrics(self):
        from opentelemetry import _logs

        root_handlers = tuple(logging.getLogger().handlers)
        log_provider = _logs.get_logger_provider()
        with (
            patch.dict(os.environ, {
                "OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED": "true",
                "OTEL_LOGS_EXPORTER": "none", "OTEL_METRICS_EXPORTER": "none",
            }, clear=True),
            patch("opentelemetry.metrics.get_meter_provider") as global_metrics,
        ):
            runtime = RouterTracing(TracingConfig("https://collector.invalid/v1/traces"))
            runtime.shutdown()
            global_metrics.assert_not_called()
        self.assertEqual(tuple(logging.getLogger().handlers), root_handlers)
        self.assertIs(_logs.get_logger_provider(), log_provider)

    def test_sdk_https_export_uses_ca_and_bearer_without_leaking_to_spans(self):
        import requests
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
        calls = []
        ca = requests.certs.where()
        environment = {
            "OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector:4318",
            "OTEL_EXPORTER_OTLP_CERTIFICATE": ca,
            "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer " + PRIVATE,
        }

        def post(session, *args, **kwargs):
            calls.append((dict(session.headers), kwargs, session.trust_env))
            response = Mock()
            response.ok = True
            response.__enter__ = Mock(return_value=response)
            response.__exit__ = Mock(return_value=False)
            return response

        with (
            patch.dict(os.environ, environment, clear=True),
            patch.object(requests.Session, "post", post),
        ):
            runtime = RouterTracing(TracingConfig.from_environment())
            try:
                with operation(runtime, "router.procedure.retrieve"):
                    pass
                self.assertTrue(runtime.provider.force_flush(timeout_millis=3000))
                self.assertEqual(len(calls), 1)
                headers, kwargs, trust_env = calls[0]
                self.assertEqual(headers["authorization"], "Bearer " + PRIVATE)
                self.assertEqual(kwargs["verify"], ca)
                self.assertFalse(kwargs["allow_redirects"])
                self.assertFalse(trust_env)
                self.assertTrue(kwargs["stream"])
                payload = ExportTraceServiceRequest.FromString(kwargs["data"])
                self.assertNotIn(PRIVATE, str(payload))
                self.assertNotIn(ca, str(payload))
            finally:
                runtime.shutdown()

    def test_failed_export_is_async_bounded_and_does_not_break_requests(self):
        from opentelemetry.sdk.trace.export import SpanExporter
        entered, release = threading.Event(), threading.Event()

        class FailingExporter(SpanExporter):
            def export(self, spans):
                entered.set()
                release.wait(timeout=3)
                raise RuntimeError(PRIVATE)

        runtime = RouterTracing(TracingConfig("http://collector/v1/traces"), exporter=FailingExporter())
        try:
            with operation(runtime, "router.procedure.retrieve"):
                pass
            self.assertTrue(entered.wait(timeout=2))
            start = time.monotonic()
            for _ in range(2200):
                with operation(runtime, "router.procedure.retrieve"):
                    pass
            self.assertLess(time.monotonic() - start, 1)
            with self.assertLogs("router_tracing", logging.WARNING) as logs:
                release.set()
                runtime.provider.force_flush(timeout_millis=3000)
            self.assertNotIn(PRIVATE, repr(logs.output))
        finally:
            release.set()
            runtime.shutdown()

    def test_standard_otlp_export_is_redacted_and_response_body_not_read(self):
        import requests
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
        session = requests.Session
        calls = []

        def post(self, *args, **kwargs):
            calls.append((args, kwargs))
            raise requests.exceptions.RequestException(PRIVATE)

        with patch.dict(os.environ, {}, clear=True), patch.object(session, "post", post):
            runtime = RouterTracing(TracingConfig("http://collector:4318/v1/traces"))
            try:
                with self.assertLogs(level=logging.WARNING) as logs:
                    with operation(runtime, "router.procedure.retrieve"):
                        pass
                    runtime.provider.force_flush(timeout_millis=3000)
                self.assertNotIn(PRIVATE, repr(logs.output))
                self.assertEqual(len(calls), 1)
                _, kwargs = calls[0]
                self.assertFalse(kwargs["allow_redirects"])
                self.assertTrue(kwargs["stream"])
                self.assertLessEqual(kwargs["timeout"], 2)
                payload = ExportTraceServiceRequest.FromString(kwargs["data"])
                self.assertEqual(
                    payload.resource_spans[0].scope_spans[0].spans[0].name,
                    "router.procedure.retrieve",
                )
            finally:
                runtime.shutdown()

    def test_global_provider_conflict_fails_visibly(self):
        with patch("opentelemetry.trace.get_tracer_provider", return_value=object()):
            with self.assertRaises(TracingInvalid):
                RouterTracing(TracingConfig("http://collector/v1/traces"))


if __name__ == "__main__":
    unittest.main()
