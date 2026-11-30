# Content-free router tracing

Tracing is off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is configured, and is also
disabled by `OTEL_SDK_DISABLED=true`. Install `requirements-tracing.txt`.
The endpoint is an OTLP HTTP base URL; `/v1/traces` is appended. Only
`http/protobuf`, parent-based trace-ID-ratio sampling and bounded exporter queues
are supported. Set `OTEL_TRACES_SAMPLER_ARG` between 0 and 1.
Set logs and metrics exporters to `none`.

Use an approved collector/network boundary. HTTPS is required when supplying
`OTEL_EXPORTER_OTLP_HEADERS` or `OTEL_EXPORTER_OTLP_CERTIFICATE`; secrets and local
certificate paths are excluded from configuration representations/errors.
Plain HTTP is available only for explicitly configured trusted local/network
collectors. Standard exporter destination/framing override headers are rejected.

The router owns a private provider rather than installing process-global
automatic instrumentation. Hosting SDK instrumentation is explicitly disabled.
Export snapshots allow only fixed operation names, service identity, bounded
method/route/status attributes, span timing and trace lineage. Prompt, question,
answer, evidence, tool arguments/results, credentials, exception text/events,
links and arbitrary attributes are not exported. Export failures are redacted
and bounded; telemetry loss must not grant authority or alter lookup results.
This contract does not govern unrelated application/SDK logs.

Only one bounded incoming W3C `traceparent` is considered; baggage/tracestate and
duplicate parents are ignored. Model and specialist calls propagate only the
approved trace context. `MIRA_TRACE_RESPONSE_HEADER=true` optionally adds
`x-mira-trace-id`; it is off by default. Gateway support is additive: an existing
caller need not send a parent or consume the response header.

```console
python -B -m unittest discover -s tests -p 'test_router_tracing.py' -v
```

Tests use in-memory exporters and mocked transports, including real host SDK
integration. They verify the content-free projection and failure handling, not
collector ingestion, networking, cloud credentials or a deployed tracing UI.
