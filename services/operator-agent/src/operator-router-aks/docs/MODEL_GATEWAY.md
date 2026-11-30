# Optional model-only gateway

The default client remains the direct Foundry client. Gateway configuration is
independent of procedure retrieval and tracing and never changes downstream
specialist agent project endpoints.

Choose **one** endpoint mode plus `FOUNDRY_MODEL_GATEWAY_API_KEY`, injected via
your secret manager (never an image, example file or log):

* `FOUNDRY_MODEL_GATEWAY_ENDPOINT`: native Foundry API prefix, preserving the
  original `/api/projects/<project>` suffix. The Foundry SDK appends its own path.
* `FOUNDRY_MODEL_GATEWAY_BASE_URL`: canonical
  `https://example-gateway.azure-api.net/default/models/openai/v1` for the
  model-only Responses adapter. Keep `FOUNDRY_PROJECT_ENDPOINT` unchanged.

Both unset means direct behavior; empty, partial, mutually exclusive or malformed
explicit settings fail startup rather than silently bypassing the gateway.
Examples are placeholders, not deployed resources. See `model-gateway.env.example`.

The model-only adapter injects `api-key` at a bounded transport. It disables
ambient OpenAI organization/project/proxy routing and SDK retries, validates the
request destination/path, and does not forward authorization, subscription keys,
baggage or tracestate. Only the optional W3C traceparent crosses this boundary.
The model call still contains the actual prompt and relevant tool output; use
only an approved model gateway. Custom gateway/DNS configuration is an operator
trust decision, not an SSRF-safe arbitrary user input.

Offline SDK/wire tests use mocked HTTP transports, including tool round trips,
streaming, status errors and destination/header rejection:

```console
python -B -m unittest discover -s tests -p 'test_model_gateway*.py' -v
```

The runtime requirements pin the inspected pre-release Foundry hosting interface
and its trace-context middleware layout. Revalidate these tests against the exact
dependency lock/image selected for deployment;
no live endpoint or deployment is verified by the offline suite.

Work IQ and Shifts require explicit `WORKIQ_APP_ID` and `WORKIQ_TENANT_ID`.
Shifts additionally requires `SHIFTS_TEAM_ID`; optional `SHIFTS_TEAM_NAME`,
`SHIFTS_GROUP_ID`, `SHIFTS_GROUP_NAME` and `SHIFTS_TEAM_TIMEZONE` scope the published
roster. No sample tenant/team identifier is used as a fallback. Only published
shifts count; active-now coverage includes overnight intervals. Missing source
coverage is not proof nobody is on call elsewhere.
