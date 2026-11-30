# Content-free telemetry boundary (offline)

`content_free.project()` projects decoded OTLP/HTTP JSON onto structural span
correlation: fixed operation names, validated hexadecimal IDs, bounded timestamps,
and numeric status. Everything else is discarded, including resource/scope
attributes and schema URLs, arbitrary operation names, prompts, responses, audio,
URLs, exceptions, events, links, trace state, and unknown fields. Malformed groups
and oversized batches fail closed. Nothing is sent or deployed.

This intentionally small subset replaces recovery of a personal collector
deployment, dashboards, ARM exports and monitoring query results. It has no
endpoint, identity, image, subscription or tenant defaults. It is independent of
the gateway and operator contributions; using it requires an explicitly reviewed
integration before **every** exporter. Merely importing it does not instrument
the applications or sanitize other logging paths.

Callers must impose an input byte limit before decoding JSON (suggested 4 MiB),
drop failed batches without logging raw input, and keep IDs opaque/random rather
than encoding content in them. Timings and correlation IDs remain operational
metadata: apply access controls and retention. Do not send customer content as
an allowed constant operation name. This is data minimization, not a compliance
certification.

Any future collector must be private, authenticated with short-lived workload
identity, use verified TLS and narrowly scoped telemetry write permission, and
exclude content independently at its ingress. No live probes or collector
activation are included. Follow the [infrastructure guide](../../docs/INFRASTRUCTURE.md)
and [rebuild playbook](../../docs/REBUILD_PLAYBOOK.md).
