# Optional reviewed Redis distribution

Bundled retrieval remains the default. Redis distribution is an explicit
`PROCEDURE_SOURCE_MODE=redis` opt-in; review `procedure.env.example` first.
No Azure provisioning, production endpoints, credentials or releases are supplied.

## Authority and failure behavior

The runtime uses read-only methods with a separately provisioned workload or
managed identity. Production transport requires TLS with certificate/hostname
verification. Azure CLI, developer, interactive and ambient environment
credentials are excluded. Grant runtime data-plane permissions for reads only;
the Python wrapper alone is not an access-control boundary.

Publishing runs separately with separate write authority. The publisher validates
the release envelope, curation, document and content hashes, scope, UTC validity
window and explicit review metadata before mutation. These fields are claims by
the publisher; Redis access policy and source review establish authenticity, not
the hashes. Do not give the runtime publisher credentials.

All keys for a source/organization share a Redis cluster hash tag. Immutable
release content and a generation-numbered control record are changed through
Lua compare-and-swap. Never retry a conflict with a guessed generation.
Withdraw/revoke must be reviewed as carefully as publish. Revoked revisions
cannot be reactivated; rollback requires retained, valid, non-revoked content.
Notification failure after a committed update is not a rollback.

The runtime polls authoritative control and revocation state; pub/sub is only
a hint. Validated snapshots have bounded freshness leases. Expired, revoked,
withdrawn, corrupt or unconfirmed authority cannot be hidden behind a warm cache.
Connectivity failure may retain a still-valid lease only within the configured
staleness bound. Status exposes degraded/unavailable state without source text.
Restart loses process-local observations; durable Redis authority and access
controls remain mandatory. Review persistence/backup/recovery before deployment.

## Configuration and tools

Install `requirements-distribution.txt`. Set the host, port, chosen identity,
cluster mode, polling/staleness/timeouts and source/organization namespaces.
Keep a read-only local curation ownership catalog for legacy alias recognition.
Enable cluster mode only to match the database's existing policy; do not change
a shared database's policy for this feature.

`tools/procedure_release.py --help` describes the offline build/validate and
explicit publish/rollback/withdraw/revoke commands. Every invocation requires
`--source` and `--organization`; release construction requires source commit,
check time, owner, review reference and bounded effective/expiry timestamps.
Publish mutations require `--expected-generation`. Review `--dry-run` first;
dry-run validates inputs without opening Redis and is **not** proof of current
generation or permissions.

GitHub federation is an explicit publisher-only `--github-oidc` opt-in. It
requires an authorized Actions job and preconfigured Entra federation. Assertions
stay in memory, use a constrained HTTPS Actions endpoint, bounded reads and no
redirect following. Do not print runner request tokens or assertions.

No service connection is needed for deterministic fake-store tests:

```console
python -B -m unittest discover -s tests -p 'test_procedure_distribution.py' -v
```

Real Redis cases run only when `PROCEDURE_TEST_REDIS_SERVER` names an installed
binary; they launch disposable loopback-only Redis with persistence disabled,
under owned project scratch directories. Never point tests at a shared service.
Unauthenticated `PROCEDURE_REDIS_LOCAL_TEST=true` accepts only literal loopback;
it is not a deployment mode.
