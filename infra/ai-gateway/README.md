# Optional Realtime API Management route

`realtime.bicep` is an opt-in module for an **existing** APIM service. No deployment
or cutover is automated. Follow [the infrastructure guide](../../docs/INFRASTRUCTURE.md)
and [rebuild gates](../../docs/REBUILD_PLAYBOOK.md); leave the voice gateway at zero
replicas until explicitly authorized.

Supply the selected APIM name, tenant ID, caller application/client ID, exact model
deployment, and backend hostname. API name and path are configurable. Treat all
template parameters as trusted, reviewed deployment configuration. Identity
strings are XML-escaped and the selected model is encoded before interpolation
into the policy expression.

The default handshake policy returns 403 **even with a valid token**. Activation
requires an explicit `enableRealtime=true` deployment. An activated handshake
requires Entra token validation, the selected caller application and Azure AI
audience, and the exact `model` query value. No subscription keys are generated.
Backend TLS validation remains enabled. No audio caching, body logging, model
provisioning, permission grants, or routing changes to existing workloads are made.

This narrowly scoped policy intentionally does not inherit service-level inbound
policies: a parent policy must not rewrite authorization or the selected model.
Review backend/outbound inherited policies and any existing API revisions before
deployment. The original caller's Azure AI token is forwarded; separately grant
only necessary inference permission on the selected backend. APIM SKU/protocol
support, backend token compatibility and handshake behavior need an approved
non-production integration test; an offline build cannot establish them.
