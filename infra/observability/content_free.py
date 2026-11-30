"""Project OTLP/HTTP JSON onto a small, content-free span schema; never send it."""

from __future__ import annotations

import re
from typing import Any


SPAN_NAMES = frozenset({
    "router.query", "router.procedure", "router.model.request",
    "router.procedure.retrieve", "realtime.connect", "realtime.audio",
    "realtime.text", "realtime.tool", "radio.turn.audio", "radio.turn.text",
})


def project_span(span: dict[str, Any]) -> dict[str, Any]:
    """Keep structural correlation only, not attributes, events, links or content."""
    name = span.get("name")
    result: dict[str, Any] = {"name": (
        name if isinstance(name, str) and name in SPAN_NAMES else "mira.operation"
    )}
    for key, size in (("traceId", 32), ("spanId", 16), ("parentSpanId", 16)):
        value = span.get(key)
        if isinstance(value, str) and re.fullmatch(rf"[0-9a-f]{{{size}}}", value):
            if int(value, 16):
                result[key] = value
    for key in ("startTimeUnixNano", "endTimeUnixNano"):
        value = span.get(key)
        if isinstance(value, str) and re.fullmatch(r"[0-9]{1,20}", value):
            if int(value) <= 2**64 - 1:
                result[key] = value
    status = span.get("status")
    if isinstance(status, dict) and type(status.get("code")) is int:
        if status["code"] in (0, 1, 2):
            result["status"] = {"code": status["code"]}
    return result


def project(payload: dict[str, Any]) -> dict[str, Any]:
    """Accept only a bounded OTLP shape. Malformed input fails closed."""
    if not isinstance(payload, dict):
        raise ValueError("Expected OTLP object")
    spans = []
    resources = payload.get("resourceSpans", [])
    if not isinstance(resources, list) or len(resources) > 256:
        raise ValueError("Invalid resource span groups")
    for resource in resources:
        if not isinstance(resource, dict):
            raise ValueError("Invalid resource span group")
        scopes = resource.get("scopeSpans", [])
        if not isinstance(scopes, list) or len(scopes) > 256:
            raise ValueError("Invalid scope span groups")
        for scope in scopes:
            if not isinstance(scope, dict) or not isinstance(scope.get("spans"), list):
                raise ValueError("Invalid scope spans")
            for span in scope["spans"]:
                if not isinstance(span, dict) or len(spans) >= 4096:
                    raise ValueError("Invalid or oversized span batch")
                spans.append(project_span(span))
    return {"resourceSpans": [{
        "resource": {"attributes": []},
        "scopeSpans": [{"scope": {"name": "mira.content_free"}, "spans": spans}],
    }]}
