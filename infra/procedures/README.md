# Opt-in procedure publication

These are **offline preparation tools**, not a deployment command or permission
to contact a service. Follow [INFRASTRUCTURE.md](../../docs/INFRASTRUCTURE.md) and
[REBUILD_PLAYBOOK.md](../../docs/REBUILD_PLAYBOOK.md). No example content, tenant
state, deployment receipts, endpoint defaults, credentials, or cache exports are
included.

## Explicit dependency

Independent privacy/authorization tests and the Realtime template do not need the
operator feature. `prepare_access.py`, `prepare_workflow_release.py`, and actual
publication **require the operator procedure-distribution contribution** under
`services/operator-agent/src/operator-router-aks/`:
`procedure_corpus.read_asset`, `procedure_release.Keys/validate_release`, publisher,
Redis adapter, `tools/procedure_release.py` and `requirements-distribution.txt`.
That contribution must be merged before enabling publication; no code is
duplicated here. CI reports dependent preparation tests as not applicable until
the modules are installed. Publication fails closed when any dependency is absent.

## Access preparation and review

Run `python infra/procedures/prepare_access.py --help` for required explicit
inputs. It creates a new ARM parameter file without contacting Azure or
overwriting an existing file. Namespace-derived ACLs deny all commands first;
the reader cannot write, publish, or execute scripts, and the separate publisher
can mutate only its scoped keys. This is a namespace boundary, **not** per-release
approval: anyone controlling the publisher identity can replace scoped content.

Neither the Bicep template nor the helper enables GitHub federation by default.
Choose `--enable-github-publisher` only after configuring the protected environment,
or supply an exact separate AKS issuer/service-account subject. Never reuse the
runtime identity. `access.bicep` creates only that dedicated identity, exact OIDC
federations, and scoped access assignments on an existing cache. It does not create
a cache or grant Azure Contributor/Owner. Runtime and publisher ACL strings have
no full-access default. Review generated ACLs before any separately approved
deployment. Do not bypass the helper with arbitrary broad ACL strings.

**Compatibility limitation:** custom ACL assignments use
`2026-05-01-preview`; older APIs may ignore the access string. Offline template
checks do not establish service support. Verify API availability and actual
reader-write denial on an isolated approved cache before production. Stop if
custom ACL enforcement is unavailable; do not fall back to full-access policies.
The [documented preview limitations](https://learn.microsoft.com/azure/redis/configure-access-permissions)
currently require Redis 7.4 without modules; Redis 8.2 preview is not supported.
Also check for pre-existing assignments: a user can have only one assignment per
instance. Bicep 0.44.1 compiles the template but has no schema for this preview
resource type (BCP081), so that build alone cannot validate its properties.

## Manual publication gates

1. Install the operator dependency. Enable branch protection on the default branch,
   with reviews for workflow, tools and release changes; restrict who may dispatch.
2. Create environment `procedure-content-production` with required reviewers,
   prevent self-review, restrict deployment to the protected default branch, and
   disable protection bypass where available. GitHub environment protection is
   administrator configuration, not something YAML can guarantee.
3. Configure the environment's dedicated OIDC identity with subject
   `repo:OWNER/REPOSITORY:environment:procedure-content-production`, issuer
   `https://token.actions.githubusercontent.com`, and audience
   `api://AzureADTokenExchange`. Grant only the prepared publisher ACL, no shared
   keys or long-lived client secrets. Keep runtime read access separate.
4. Set environment variables `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
   `PROCEDURE_SOURCE_NAMESPACE`, `PROCEDURE_ORGANIZATION_NAMESPACE`,
   `PROCEDURE_REDIS_HOST`. Set **repository** variable
   `PROCEDURE_PUBLISHING_ENABLED=true` only when ready; it is required by the
   job-level gate before the environment starts. Redis uses verified TLS, port
   10000 and cluster mode; adapt only after reviewing the operator transport.
5. Commit reviewed JSON under `procedure-releases/` on the default branch.
   Dispatch manually with the exact canonical release revision, reviewed current
   generation, and explicit confirmation. Generation zero is only for a knowingly
   new scope. No PR or push event publishes content.

The workflow requires the protected default-branch context and both activation
flags, pins actions to commit SHAs, checks out the selected immutable commit with
no persisted credentials, stages only repository-contained release JSON, validates
the revision and namespace offline, then exchanges OIDC in memory and publishes
with generation compare-and-set. Only the publication job has `id-token: write`.
Input strings go through environment variables and argument arrays, not shell
interpolation. No Azure login/deployment action is used.

Dependencies are version-pinned by the operator manifest and installed through
the configured Microsoft Python index. They are not hash-locked; review supply-chain
policy before activation. Workflow actions are pinned official upstream releases;
an organization's action allowlist still needs administrator approval.

No staged release or error body is uploaded as a public artifact. Runner-local
content is removed on success/failure; forced runner loss may bypass cleanup.
Use private ephemeral hosted runners. A failure after a commit must be investigated
against the active generation; do not blindly retry. A committed release whose
notification failed needs reconciliation, not another publication.

## Offline validation

```text
python -B -m unittest discover -s infra/observability/tests -v
python -B -m unittest discover -s infra/procedures/tests -p test_workflow_policy.py -v
```

After installing the operator contribution, run all preparation tests:
`python -B -m unittest discover -s infra/procedures/tests -v`.
These commands do not connect to Redis, Azure, model endpoints or radios.
