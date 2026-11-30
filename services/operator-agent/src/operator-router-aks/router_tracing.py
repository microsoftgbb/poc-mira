"""Opt-in, content-free tracing. Never install a process-global tracer provider."""

from __future__ import annotations

import functools
import ipaddress
import logging
import math
import os
import re
import ssl
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from urllib.parse import urlsplit


class TracingInvalid(ValueError):
    """Invalid explicit telemetry configuration must fail before serving requests."""


class _HeaderLogFilter(logging.Filter):
    def filter(self, record):
        # The SDK's parser otherwise includes malformed credential text in warnings.
        record.msg = "Invalid OTLP header configuration"
        record.args = ()
        record.exc_info = None
        record.exc_text = None
        record.stack_info = None
        return True


def _export_headers(value):
    from opentelemetry.util.re import parse_env_headers
    from requests.exceptions import InvalidHeader
    from requests.utils import check_header_validity

    parser_logger = logging.getLogger("opentelemetry.util.re")
    if not any(isinstance(f, _HeaderLogFilter) for f in parser_logger.filters):
        parser_logger.addFilter(_HeaderLogFilter())
    if not value or len(value) > 8192 or any(ord(c) < 32 or ord(c) > 126 for c in value):
        raise TracingInvalid("OTEL_EXPORTER_OTLP_HEADERS must contain valid HTTP headers")
    headers = dict(parse_env_headers(value, liberal=True))
    try:
        if len(headers) != len(value.split(",")):
            raise ValueError
        for name, content in headers.items():
            if not re.fullmatch(r"[!#$%&'*+\-.^_`|~0-9a-z]+", name) or not content:
                raise ValueError
            # Keep the exporter in control of destination and HTTP framing.
            if name in (
                "host", "content-length", "transfer-encoding", "connection",
                "content-type", "content-encoding", "proxy-authorization",
            ):
                raise ValueError
            if any(ord(c) < 32 or ord(c) > 126 for c in content):
                raise ValueError
            check_header_validity((name, content))
    except (ValueError, InvalidHeader):
        # requests' InvalidHeader embeds the supplied value; never surface it.
        raise TracingInvalid("OTEL_EXPORTER_OTLP_HEADERS must contain valid HTTP headers") from None
    return headers


@dataclass(frozen=True)
class TracingConfig:
    endpoint: str
    service_name: str = "operator-router"
    sample_ratio: float = 1.0
    response_header: bool = False
    certificate_file: str | None = field(default=None, repr=False)
    exporter_headers: dict[str, str] = field(default_factory=dict, repr=False)

    @classmethod
    def from_environment(cls, environment=None):
        env = os.environ if environment is None else environment
        disabled = env.get("OTEL_SDK_DISABLED", "false").lower()
        if disabled not in ("true", "false"):
            raise TracingInvalid("OTEL_SDK_DISABLED must be true or false")
        if disabled == "true":
            return None
        endpoint = env.get("OTEL_EXPORTER_OTLP_ENDPOINT")
        if endpoint is None:
            if "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" in env:
                raise TracingInvalid("Use OTEL_EXPORTER_OTLP_ENDPOINT for router tracing")
            return None
        try:
            parsed = urlsplit(endpoint)
            host = parsed.hostname
            if (
                not endpoint or len(endpoint) > 2048
                or any(ord(c) < 33 or ord(c) > 126 for c in endpoint)
                or any(c in endpoint for c in ("\\", "?", "#", "%"))
                or parsed.scheme not in ("http", "https") or not host
                or parsed.username is not None or parsed.password is not None
                or parsed.netloc.endswith(":")
                or (parsed.port is not None and not 1 <= parsed.port <= 65535)
                or "//" in parsed.path
                or any(p in (".", "..") for p in parsed.path.split("/"))
            ):
                raise ValueError
            try:
                ipaddress.ip_address(host)
            except ValueError:
                if len(host) > 253 or any(
                    not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", p)
                    for p in host.split(".")
                ):
                    raise ValueError
        except ValueError:
            raise TracingInvalid("OTEL_EXPORTER_OTLP_ENDPOINT must be a safe HTTP(S) base URL") from None
        for key in env:
            if key.startswith("OTEL_EXPORTER_OTLP_") and key not in (
                "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_PROTOCOL",
                "OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_HEADERS",
            ):
                raise TracingInvalid(f"{key} is not supported by router tracing")
        for signal in ("OTEL_LOGS_EXPORTER", "OTEL_METRICS_EXPORTER"):
            if env.get(signal, "none") != "none":
                raise TracingInvalid(f"Router tracing requires {signal}=none")
        certificate = env.get("OTEL_EXPORTER_OTLP_CERTIFICATE")
        raw_headers = env.get("OTEL_EXPORTER_OTLP_HEADERS")
        if (certificate is not None or raw_headers is not None) and parsed.scheme != "https":
            raise TracingInvalid("OTLP certificates and authentication headers require HTTPS")
        if certificate is not None:
            try:
                if not certificate:
                    raise ValueError
                ssl.create_default_context(cafile=certificate)
            except (ValueError, OSError):
                raise TracingInvalid("OTEL_EXPORTER_OTLP_CERTIFICATE must be a readable CA bundle") from None
        headers = _export_headers(raw_headers) if raw_headers is not None else {}
        if env.get("OTEL_PROPAGATORS", "tracecontext") != "tracecontext":
            raise TracingInvalid("Router tracing requires OTEL_PROPAGATORS=tracecontext")
        if env.get("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf") != "http/protobuf":
            raise TracingInvalid("Router tracing requires OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf")
        service = env.get("OTEL_SERVICE_NAME", "operator-router")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", service):
            raise TracingInvalid("OTEL_SERVICE_NAME must be a bounded service identifier")
        if env.get("OTEL_TRACES_SAMPLER", "parentbased_traceidratio") != "parentbased_traceidratio":
            raise TracingInvalid("Router tracing requires parentbased_traceidratio sampling")
        try:
            ratio = float(env.get("OTEL_TRACES_SAMPLER_ARG", "1.0"))
            if not math.isfinite(ratio) or not 0 <= ratio <= 1:
                raise ValueError
        except ValueError:
            raise TracingInvalid("OTEL_TRACES_SAMPLER_ARG must be between zero and one") from None
        header = env.get("MIRA_TRACE_RESPONSE_HEADER", "false").lower()
        if header not in ("true", "false"):
            raise TracingInvalid("MIRA_TRACE_RESPONSE_HEADER must be true or false")
        return cls(
            endpoint.rstrip("/") + "/v1/traces", service, ratio, header == "true",
            certificate, headers,
        )


class _ExportLogFilter(logging.Filter):
    def filter(self, record):
        # The stock OTLP exporter logs response reasons and RequestException URLs.
        record.msg = "Router trace export unavailable; batch may be dropped"
        record.args = ()
        record.exc_info = None
        record.exc_text = None
        record.stack_info = None
        return record.levelno >= logging.WARNING


def _safe_snapshot(span, resource):
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope
    from opentelemetry.trace import SpanContext, SpanKind, Status

    def clean_context(context):
        if context is None:
            return None
        return SpanContext(
            context.trace_id, context.span_id, context.is_remote, context.trace_flags,
        )

    attributes = {}
    if span.name in {
        method + " " + route
        for method in RouterTraceMiddleware.METHODS | {"_OTHER"}
        for route in RouterTraceMiddleware.ROUTES
    }:
        method, route = span.name.split(" ", 1)
        kind = SpanKind.SERVER
        attributes = {"http.request.method": method, "http.route": route}
    elif span.name == "router.model.request":
        kind = SpanKind.CLIENT
    elif span.name in (
        "router.procedure.retrieve", "router.tool.ask_workiq",
        "router.tool.get_shift_schedule", "router.tool.ask_assurance_orchestrator",
        "router.tool.ask_collaboration_evidence_expert",
    ):
        kind = SpanKind.INTERNAL
    else:
        return None
    status = span.attributes.get("http.response.status_code")
    if type(status) is int and 100 <= status <= 599:
        attributes["http.response.status_code"] = status
    # A downstream SDK can mutate the active span. Enforce the privacy contract
    # again at export, including status descriptions, events, links and resources.
    return ReadableSpan(
        name=span.name, context=clean_context(span.context),
        parent=clean_context(span.parent), resource=resource,
        attributes=attributes, kind=kind, status=Status(span.status.status_code),
        start_time=span.start_time, end_time=span.end_time,
        instrumentation_scope=InstrumentationScope("mira.operator_router", "1"),
    )


class RouterTracing:
    def __init__(self, config, *, exporter=None):
        from opentelemetry import propagate, trace
        from opentelemetry.metrics import NoOpMeterProvider
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import SpanLimits, TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
        from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

        # A second provider alongside auto-instrumentation could export private SDK spans.
        if not isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
            raise TracingInvalid("Remove global tracing/auto-instrumentation before enabling router tracing")
        self.config = config
        no_metrics = NoOpMeterProvider()
        self.propagator = TraceContextTextMapPropagator()
        propagate.set_global_textmap(self.propagator)
        if exporter is None:
            import requests
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

            export_logger = logging.getLogger("opentelemetry.exporter.otlp.proto.http.trace_exporter")
            if not any(isinstance(f, _ExportLogFilter) for f in export_logger.filters):
                export_logger.addFilter(_ExportLogFilter())
            session = requests.Session()
            # No workstation proxies, netrc credentials, or HTTP redirects for telemetry.
            session.trust_env = False
            original_post = session.post

            def post(*args, **kwargs):
                with original_post(*args, allow_redirects=False, stream=True, **kwargs) as response:
                    return response

            session.post = post
            exporter = OTLPSpanExporter(
                endpoint=config.endpoint, certificate_file=config.certificate_file,
                headers=config.exporter_headers, timeout=2.0, session=session,
                meter_provider=no_metrics,
            )

        resource = Resource({"service.name": config.service_name, "service.namespace": "mira"})

        class FailSafeExporter(SpanExporter):
            def export(self, spans):
                try:
                    safe = [clean for span in spans if (clean := _safe_snapshot(span, resource))]
                    return exporter.export(safe) if safe else SpanExportResult.SUCCESS
                except Exception:
                    logging.getLogger(__name__).warning("Router trace export unavailable; batch dropped")
                    return SpanExportResult.FAILURE

            def shutdown(self):
                try:
                    exporter.shutdown()
                except Exception:
                    logging.getLogger(__name__).warning("Router trace exporter shutdown incomplete")

        self.provider = TracerProvider(
            resource=resource,
            sampler=ParentBased(TraceIdRatioBased(config.sample_ratio)),
            span_limits=SpanLimits(
                max_attributes=8, max_attribute_length=128, max_events=0, max_links=0,
            ),
            shutdown_on_exit=False,
            meter_provider=no_metrics,
        )
        self.provider.add_span_processor(BatchSpanProcessor(
            FailSafeExporter(), max_queue_size=2048, max_export_batch_size=128,
            schedule_delay_millis=1000, export_timeout_millis=2000,
            meter_provider=no_metrics,
        ))
        self.tracer = self.provider.get_tracer("mira.operator_router", "1")

    @contextmanager
    def span(self, name, *, kind=None, context=None, attributes=None):
        from opentelemetry import baggage, context as otel_context
        from opentelemetry.trace import SpanKind, StatusCode

        token = otel_context.attach(baggage.clear(context))
        try:
            with self.tracer.start_as_current_span(
                name, kind=kind or SpanKind.INTERNAL, attributes=attributes,
                record_exception=False, set_status_on_exception=False,
            ) as span:
                try:
                    yield span
                except BaseException:
                    span.set_status(StatusCode.ERROR)
                    raise
        finally:
            otel_context.detach(token)

    def shutdown(self):
        self.provider.shutdown()


def operation(telemetry, name):
    return telemetry.span(name) if telemetry is not None else nullcontext()


def traced_tool(telemetry, name):
    def decorate(function):
        @functools.wraps(function)
        def wrapped(*args, **kwargs):
            with operation(telemetry, "router.tool." + name):
                return function(*args, **kwargs)
        return wrapped
    return decorate


def tool_unavailable(telemetry):
    if telemetry is not None:
        from opentelemetry import trace
        trace.get_current_span().set_status(trace.StatusCode.ERROR)


def response_status(span, status):
    if span is not None:
        from opentelemetry.trace import StatusCode
        span.set_attribute("http.response.status_code", status)
        if status >= 500:
            span.set_status(StatusCode.ERROR)


class RouterTraceMiddleware:
    """Own the inbound context outside procedure interception and the model host."""

    ROUTES = frozenset(("/responses", "/procedures/responses", "/procedures/status"))
    METHODS = frozenset(("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"))

    def __init__(self, app, *, telemetry):
        self.app, self.telemetry = app, telemetry

    async def __call__(self, scope, receive, send):
        if (
            self.telemetry is None or scope["type"] != "http"
            or scope.get("path") not in self.ROUTES
        ):
            await self.app(scope, receive, send)
            return
        from opentelemetry.context import Context
        from opentelemetry.trace import SpanKind, StatusCode

        # Ignore baggage, tracestate and duplicate traceparent headers altogether.
        parents = [
            v for k, v in scope.get("headers", []) if k.lower() == b"traceparent"
        ]
        carrier = {}
        if len(parents) == 1 and len(parents[0]) <= 256:
            carrier["traceparent"] = parents[0].decode("ascii", errors="replace")
        context = self.telemetry.propagator.extract(carrier, context=Context())
        route = scope["path"]
        method = scope.get("method", "")
        method = method if method in self.METHODS else "_OTHER"
        with self.telemetry.span(
            method + " " + route, kind=SpanKind.SERVER, context=context,
            attributes={"http.request.method": method, "http.route": route},
        ) as span:
            async def traced_send(message):
                if message["type"] == "http.response.start":
                    status = message["status"]
                    span.set_attribute("http.response.status_code", status)
                    if status >= 500:
                        span.set_status(StatusCode.ERROR)
                    if self.telemetry.config.response_header:
                        message = dict(message)
                        message["headers"] = [
                            (k, v) for k, v in message.get("headers", [])
                            if k.lower() != b"x-mira-trace-id"
                        ] + [(b"x-mira-trace-id", format(span.get_span_context().trace_id, "032x").encode())]
                await send(message)

            await self.app(scope, receive, traced_send)


def install_router_tracing(server, telemetry):
    # core 2.1.0 always installs this middleware, even with observability disabled.
    # Leaving it inside ours resets model/tool parents to the original caller and
    # introduces baggage from x-request-id. Remove ONLY this inspected SDK layer.
    from azure.ai.agentserver.core._tracing import TraceContextMiddleware

    if server.middleware_stack is not None:
        raise TracingInvalid("Router tracing must be installed before host startup")
    matches = [m for m in server.user_middleware if m.cls is TraceContextMiddleware]
    if len(matches) != 1:
        raise TracingInvalid("Unsupported hosting SDK trace-context middleware layout")
    server.user_middleware.remove(matches[0])
    server.add_middleware(RouterTraceMiddleware, telemetry=telemetry)


def model_http_client(base_url, telemetry, *, api_key=None):
    """Bound model requests to one Responses URL; never capture bodies or credentials."""
    from openai import DefaultAsyncHttpxClient, Timeout
    from opentelemetry.trace import SpanKind, StatusCode

    expected = urlsplit(base_url)

    class ModelHttpClient(DefaultAsyncHttpxClient):
        async def send(self, request, **kwargs):
            target = urlsplit(str(request.url))
            # Only the fixed model Responses URL gets correlation. Do not leak it
            # to arbitrary destinations or follow redirects carrying model auth.
            if (
                (target.scheme, target.hostname, target.port or 443)
                != (expected.scheme, expected.hostname, expected.port or 443)
                or target.path != expected.path.rstrip("/") + "/responses"
                or (
                    api_key is not None
                    and (request.method != "POST" or target.query or target.fragment)
                )
            ):
                raise TracingInvalid("Unexpected model HTTP destination")
            with (
                telemetry.span("router.model.request", kind=SpanKind.CLIENT)
                if telemetry is not None else nullcontext()
            ) as span:
                for key in ("traceparent", "tracestate", "baggage"):
                    request.headers.pop(key, None)
                if api_key is not None:
                    for key in (
                        "authorization", "api-key", "ocp-apim-subscription-key",
                        "openai-organization", "openai-project",
                    ):
                        request.headers.pop(key, None)
                    request.headers["api-key"] = api_key
                if telemetry is not None:
                    telemetry.propagator.inject(request.headers)
                kwargs["follow_redirects"] = False
                response = await super().send(request, **kwargs)
                if span is not None:
                    span.set_attribute("http.response.status_code", response.status_code)
                    if response.status_code >= 400:
                        span.set_status(StatusCode.ERROR)
                return response

    if api_key is not None:
        # Model gateway mode does not inherit workstation proxy/netrc settings.
        return ModelHttpClient(
            trust_env=False, follow_redirects=False, timeout=Timeout(60, connect=5),
        )
    return ModelHttpClient()


def traced_project_client(endpoint, credential, telemetry):
    """Public AIProjectClient extension point; model-only, no downstream tool changes."""
    from azure.ai.projects.aio import AIProjectClient

    class TracedProjectClient(AIProjectClient):
        def get_openai_client(self, **kwargs):
            kwargs["http_client"] = model_http_client(
                endpoint.rstrip("/") + "/openai/v1", telemetry,
            )
            return super().get_openai_client(**kwargs)

    return TracedProjectClient(endpoint=endpoint, credential=credential)
