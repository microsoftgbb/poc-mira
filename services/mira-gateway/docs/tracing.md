# Gateway tracing (off by default)

The Go gateway uses the standard OpenTelemetry SDK and OTLP HTTP/protobuf exporter.
Send traces to a **private collector**, which owns forwarding to Azure Monitor /
Application Insights. The gateway does not ingest Application Insights connection
strings, export logs, or export OTel metrics. No cloud resources are created here.

## Configuration

Default-off example:

```sh
OTEL_SDK_DISABLED=true
```

Explicit opt-in example (deployment configuration is intentionally not changed):

```sh
OTEL_SDK_DISABLED=false
OTEL_TRACES_EXPORTER=otlp
OTEL_LOGS_EXPORTER=none
OTEL_METRICS_EXPORTER=none
OTEL_SERVICE_NAME=mira-gateway
OTEL_EXPORTER_OTLP_ENDPOINT=https://collector.example.com:4318
OTEL_EXPORTER_OTLP_CERTIFICATE=/var/run/mira-telemetry/ca.crt
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_PROPAGATORS=tracecontext
OTEL_TRACES_SAMPLER=parentbased_always_on
OTEL_EXPORTER_OTLP_TIMEOUT=2000
```

Inject `OTEL_EXPORTER_OTLP_HEADERS` from the collector's server-side Secret with
the value `Authorization=Bearer <secret>` (the SDK also accepts percent-encoded
spaces). Do not put that value in source, shell history, or logs. Mount the
collector CA at the certificate path above; certificate hostname verification
requires the collector's configured DNS name in its certificate SAN. Do not rely
on network policies unless the target environment enforces them.
TLS verifies the collector; its bearer authenticator must
reject unauthorized ingestion. Collector certificate/Secret creation and
authentication configuration are owned by the separate deployment work.

- Without an explicit OTLP endpoint, tracing stays off. Explicit
  `OTEL_TRACES_EXPORTER=otlp` without an endpoint is a startup error.
  `OTEL_SDK_DISABLED=true` or `OTEL_TRACES_EXPORTER=none` disables tracing.
- `OTEL_EXPORTER_OTLP_ENDPOINT` is a base URL: `/v1/traces` is appended.
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` overrides it and is the **complete** traces
  URL (the HTTPS service URL above plus `/v1/traces`).
  Endpoint credentials, query strings, and fragments are rejected.
- Only `http/protobuf` is supported. The signal-specific protocol, headers,
  compression, and timeout settings take precedence over their general OTLP
  equivalents. Standard OTLP headers may supply collector authentication; use
  secret injection, never checked-in credentials. Compression supports `gzip`
  and `none`. `OTEL_EXPORTER_OTLP_CERTIFICATE` supplies a PEM private CA;
  `OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE` takes precedence. Without it TLS uses
  system trust. Standard general/signal-specific `CLIENT_CERTIFICATE` and
  `CLIENT_KEY` settings also support optional mTLS and must be supplied together.
  Missing, unreadable, or invalid certificate/key files fail startup without
  printing paths or parser errors. Files are loaded at startup; restart after
  rotation. TLS 1.2+ and hostname/chain verification are required; insecure
  settings are rejected. Authentication headers or certificate settings require
  HTTPS. Plain HTTP without either remains supported for local development; use
  authenticated HTTPS in AKS.
  Redirects are rejected so neither bearer credentials nor telemetry can be
  forwarded to a different endpoint or downgraded to HTTP.
- Export timeout is in milliseconds, default 2000, range 1–10000.
- Supported samplers: `always_on`, `always_off`, `parentbased_always_on` (default),
  `parentbased_always_off`, `traceidratio`, `parentbased_traceidratio`.
  Ratio samplers require `OTEL_TRACES_SAMPLER_ARG` in `[0,1]`.
- The only configured resource attribute is `service.name` (default
  `mira-gateway`). Use a static deployment-level name, **never** a person/session
  identifier. `OTEL_RESOURCE_ATTRIBUTES` and propagators other than `tracecontext`
  are rejected. Host, process, user, cloud-resource and environment detectors are
  not enabled.
- Invalid supported configuration fails startup with `tracing.config_invalid`
  and a safe error; endpoint/header/credential values are not echoed. Collector
  unavailability does **not** fail startup or affect readiness.

Queue and safety bounds deliberately override standard `OTEL_BSP_*` /
`OTEL_SPAN_*` environment tuning: 1024 queued spans, 128 spans per batch, 1-second
batch interval, 32 events and 4 links per span, 16 attributes, 128-character
attribute values. The SDK drops spans when its queue fills; it never blocks the
radio thread on export. Export retries are disabled. Shutdown flushes within a
3-second independent deadline and may discard undelivered traces. A generic
`tracing.export_failed` warning is rate-limited to once per minute; shutdown
failure reports `tracing.shutdown_incomplete`. Neither includes exporter errors.

## Trace shape and propagation

Each dequeued transmission/text message processed by the conversation manager
starts a new root (`radio.turn.audio` / `radio.turn.text`). This measures gateway
turn processing, not radio capture or time spent waiting in the receive queue.
Ignored/non-wake transmissions finish without a Realtime connection.

```text
radio.turn.audio                    [new root for each turn]
  link -> realtime.connect          [one finite, independent connection setup]
  realtime.audio
    realtime.tool
      router.query | router.procedure   [CLIENT; traceparent injected]
    realtime.filler                      [when needed; concurrent with lookup]
      radio.reply.audio
  radio.reply.audio
```

`realtime.connect` spans token acquisition, the **actual** WebSocket handshake
and session configuration, then ends. Its W3C context is injected into that
handshake. Each active turn links to the retained connection SpanContext; a
connection is not recreated or represented by an indefinitely open span. The
first turn adds its link after setup succeeds. Failed setup cannot provide a
persistent connection link. Connection and turn sampling are independent; a link
can reference an unsampled connection.

Links are constructed from trace ID, span ID and trace flags **only**, with no
attributes or tracestate, even if the source context contains them. This is an
intentional source-side guarantee, independent of the collector's ability to
sanitize individual link tracestate or attributes.

Realtime turn spans include bounded, fixed-name events for audio preparation,
response requested, first nonempty audio delta, and response completion. Tool
continuations and filler are marked separately. The first-audio event is emitted
once per response, not per audio frame. Router client spans cover HTTP plus result
parsing; both normal and procedure routes propagate the current turn/tool context.
The concurrent lookup/filler path passes that context through its goroutine.
Audio and text reply spans include interim and final sends.

W3C **tracecontext only** is injected. No baggage is propagated. There is no
HTTP auto-instrumentation capturing URL/path/query/headers/body, and there are
no span attributes for audio, prompts, transcripts, tool names/arguments/results,
channel/speaker/account/session/response IDs, credentials, or request IDs.
Even opaque service-returned IDs are deliberately omitted. Error status uses a
fixed safe description, never `RecordError` or raw SDK/request errors.
Existing application logs are unchanged and are **not** bridged to OTel; treat
their pre-existing privacy/retention policy separately.

Keep `OTEL_LOGS_EXPORTER=none` and `OTEL_METRICS_EXPORTER=none` in the deployed
environment. Do not attach stdout/slog bridges to this trace pipeline: ordinary
logs can contain transcript or tool content. Only the explicit fixed-name spans
and events above are exported. Collector-side status-description clearing and
attribute/event allowlists are additional defenses, not substitutes for this
source-side exclusion. Export failure does not change application HTTP status,
request results, or readiness.

The Realtime wire protocol cannot carry a fresh W3C header for each message on an
existing socket. The handshake is correlated only with connection setup; do not
interpret remote model spans as children of every later turn. APIM may choose not
to preserve the handshake headers downstream. Go → router trace propagation is
independent of that limitation and needs compatible router instrumentation.

## Validation and release boundary

```sh
go test ./internal/tracing ./internal/azure ./internal/conversation ./internal/foundryiq
go test ./...
go test -race ./internal/tracing ./internal/azure ./internal/conversation ./internal/foundryiq
go vet ./...
```

Tests use local fake HTTP/WebSocket servers and the real OTel SDK, including
OTLP protobuf export/path precedence, connection links, tool goroutine parenting,
content exclusion, auth preservation, private-CA HTTPS/bearer export, untrusted
server and redirect rejection, a stalled exporter, queue overflow, and
bounded/idempotent shutdown. They do not contact Azure or the live radio channel.

The module declares Go 1.25. The existing production Dockerfile builds with
`CGO_ENABLED=1` and `-tags "opus whisper"` plus native Opus/Whisper libraries and a
Whisper model. Untagged unit tests/builds use stubs and do not prove native audio
runtime behavior. Build from the reviewed source revision and retain its native
audio dependencies. Tracing itself does not change application routes,
authorization, Kubernetes manifests, or deployment images.
Collector/App Insights reachability, ingestion and native-image release validation
remain separate rollout work.

## Radio-silent deployed acceptance probe

`cmd/traceprobe` is a separate, explicitly invoked binary; the normal gateway has
no probe flag. It never constructs a Zello client, connects to Zello, requires
Zello credentials, or transmits audio to a channel. It does make billable
synthetic requests to the configured router and Realtime deployment.

Build it alongside the gateway using the same source, toolchain and native
library flags as the existing production build:

```sh
go build -tags "opus whisper" -trimpath -ldflags="-s -w" -o bin/mira-trace-probe ./cmd/traceprobe
```

Build binaries for the target runtime's operating system and architecture with
its native dependencies; a local Darwin/stub build is not a production
replacement. Pin the reviewed runtime image and compatible Whisper revision in
your release process. This document does not change the Dockerfile or perform
that build/deployment.

Run in an isolated pod with workload identity, the HTTPS collector configuration
above (including its CA and server-side bearer Secret), and:

- `AZURE_OPENAI_ENDPOINT` pointing at your configured Realtime endpoint or gateway.
- `AZURE_OPENAI_REALTIME_DEPLOYMENT` (legacy `AZURE_OPENAI_DEPLOYMENT_NAME` fallback
  is accepted), optional `AZURE_OPENAI_REALTIME_VOICE`.
- `FOUNDRY_IQ_DIRECT_ENDPOINT` pointing at your configured router service;
  optional `FOUNDRY_IQ_DIRECT_API_KEY` if that endpoint requires it.
- `OTEL_TRACES_SAMPLER=always_on` for deterministic acceptance capture.

```sh
/usr/local/bin/mira-trace-probe --run --timeout 90s \
  --question "Which operating procedure sources are available?"
```

Use `--procedure` to explicitly exercise `/procedures/responses` instead of the
general `/responses` route, supplying a supported synthetic procedure question.
It never supplies a speaker, account link, or personal context. The command
ignores all Zello and per-user linking configuration. `--run` is mandatory;
tracing must be enabled and the synthetic root recording before network work
begins. Deadline is 90 seconds by default, at most 2 minutes, plus the independent
3-second exporter shutdown bound.

The root is named `synthetic.gateway.acceptance`, marked `test.synthetic=true`.
The real Go router client propagates its child context. A separate real Realtime
connection is opened and linked to the synthetic root; the existing audio
response path requests **READY** with tools disabled. Generated PCM is counted
and discarded in memory—never transmitted, written to disk, transcribed, or
printed. This proves audio generation, not semantic speech recognition of the
returned phrase. The session closes on completion/cancellation.

The JSON `traceprobe.complete` receipt includes only the synthetic trace ID,
`router_ok`, `realtime_ok`, and `audio_samples_discarded`. Ordinary upstream
client logs are suppressed; questions, results, audio, credentials and raw
errors are not printed. Exit status is 0 when both requests succeed, 1 for
request failure, 2 for missing opt-in/invalid configuration/non-recording traces.
Exit 0 alone is **not ingestion proof**: collector export deliberately remains
best-effort. Independently verify this trace ID and its linked connection in
Application Insights, including router/APIM children available from their own
instrumentation. This synthetic receipt is not a human radio-turn acceptance.
