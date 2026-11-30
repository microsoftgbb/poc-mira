# Curated procedure retrieval

Retrieval is **disabled by default** and independent of the model gateway and
tracing. The general router keeps its existing behavior when disabled. This is
reference retrieval, not live operational data or permission to perform work.

No operational corpus, customer data, approval release, or external source
checkout is included. `tests/fixtures/` contains only synthetic test content;
it is excluded from Docker builds and must not be used as operating guidance.

## Assets and activation

Have the source owner review explicitly selected Markdown files and a curation
catalog. The catalog names source/organization namespaces, exact documents,
reviewed question aliases, and whole level-two sections for each retrieval topic.
Export deterministically, without network access:

```console
python tools/export_procedure_corpus.py --source-root reviewed-source \
  --curation reviewed-curation.json --output reviewed-corpus.json
```

Mount reviewed assets read-only outside the image. Configure paths and namespaces
using `procedure.env.example`, set an independently reviewed corpus revision when
pinning is required, then explicitly enable `PROCEDURE_RETRIEVAL_ENABLED=true`.
Unset/false leaves retrieval disabled; malformed explicit configuration fails
startup. Bundled mode does not connect to Redis or acquire cloud credentials.

## HTTP contract

`POST /procedures/responses` accepts only:

```json
{"input":"What does the reviewed procedure say?","retrieval_source":"curated_procedures"}
```

The dedicated endpoint searches sections in the configured organization only.
It returns `retrieval_source`, `output_text`, and `retrieval.status/evidence`.
Evidence carries source-relative document IDs, section headings, hashes and
source/organization scope; it is not a public URL or a live approval.
Malformed requests fail locally; an unavailable dedicated source returns 503
without querying a model or another source. `GET /procedures/status` exposes
bounded operational state, not excerpts.

Legacy stateless, non-streaming `POST /responses` is intercepted only for exact
reviewed aliases. Other questions, streaming/conversation shapes and non-procedure
requests pass unchanged to the original host. Failed owned lookups never silently
substitute another authority. Middleware replays consumed ASGI bodies on pass-through.
Question/body limits, JSON ambiguity checks and output budgets are enforced.

Only immutable evidence is cached, never generated answers. Cache entries are
bounded by count and TTL and scoped to source, organization, configuration and
content revisions. Changed or invalid assets invalidate warm evidence.
Hashes establish integrity, **not publisher authenticity**.

The service itself does not authenticate callers: enforce network isolation and
caller authorization at the hosting boundary before enabling these routes.
Retrieved text remains untrusted source material; it grants no tool authority.

## Offline validation

From this directory, with test dependencies installed:

```console
python -B -m unittest discover -s tests -p 'test_procedure_retrieval.py' -v
python -B tools/benchmark_procedure_retrieval.py \
  --curation tests/fixtures/curation.json --corpus tests/fixtures/corpus.json \
  --cold-runs 2 --warm-runs 3
```

The benchmark uses synthetic fixtures and ASGI in-process calls; it measures
neither cloud/network latency nor radio/audio performance.
See [Redis distribution](PROCEDURE_REDIS.md), [local demo](PROCEDURE_REDIS_DEMO.md)
and [tracing](TRACING.md).
