# Copyright (c) Microsoft. All rights reserved.
#
# Operator voice router -- AKS self-hosted variant.
#
# General routing follows ../operator-router/main.py (the Foundry
# hosted-agent variant): reads the caller's question, decides which of the
# two Waypoint specialist agents (assurance-orchestrator,
# collaboration-evidence-expert) actually owns it, calls that agent's own
# Foundry Responses API endpoint, and relays the answer back.
# The default-off curated procedure middleware can answer reviewed standalone
# procedure questions with local source excerpts before entering that route.
# See docs/PROCEDURE_RETRIEVAL.md for source authority and activation boundaries.
#
# Why this variant exists: live testing (2026-09-01) measured 74-82s for
# EVERY call to the Foundry-hosted operator-router, including calls within
# the same warm conversation (previous_response_id chained correctly, only
# ~5-10s faster than a genuinely cold call) -- Foundry hosted-agent
# sandboxes have no pre-warm/min-instance option (confirmed: the SDK's
# HostedAgentDefinition exposes only cpu/memory/environment_variables/
# container_configuration/protocol_versions/code_configuration, nothing
# resembling a keep-warm or minimum-instance setting), so this tax is
# unavoidable on every single voice question if this hop stays
# Foundry-hosted. For a voice channel, that's not acceptable.
#
# This variant removes the FIRST hop's cold-start entirely (mira-gateway
# calls this pod directly in-cluster, no per-call sandbox to provision --
# same reasoning as operator-persona-agent-aks's own module docstring).
# The two downstream Waypoint agents this router still calls
# (assurance-orchestrator, collaboration-evidence-expert) remain
# Foundry-hosted -- they are the Waypoint team's own agents, not owned by
# this repo, so their own cold start is a separate, currently unaddressed
# cost outside this change's scope.
#
# azure-ai-agentserver (which agent_framework_foundry_hosting/
# ResponsesHostServer is built on) is a generic Starlette/ASGI host meant
# for "Azure AI Hosted Agent containers" broadly, not exclusively Foundry's
# managed hosting runtime -- confirmed by inspecting its run() method
# (binds 0.0.0.0:$PORT, defaulting to 8088, with no Foundry-specific
# inbound-auth requirement). So the exact same server class runs fine as a
# plain Deployment in AKS behind a ClusterIP Service, same pattern already
# proven by operator-persona-agent-aks.

import logging
import os
from typing import Annotated, Optional

import httpx
from agent_framework import Agent, tool
from agent_framework.foundry import FoundryChatClient
from agent_framework_foundry_hosting import ResponsesHostServer
from azure.ai.agentserver.responses import InMemoryResponseProvider
from azure.core.credentials import TokenCredential
from azure.identity import DefaultAzureCredential
from dotenv import load_dotenv

from model_gateway import ModelGatewayConfig, responses_gateway_client
from procedure_http import install_procedure_retrieval
from procedure_retrieval import ProcedureConfig
from router_tracing import (
    RouterTracing, TracingConfig, install_router_tracing, traced_project_client,
    traced_tool, tool_unavailable,
)
from shifts_client import DEFAULT_TEAM_NAME, SCHEDULING_GROUP_NAME, ShiftsUnavailable, get_shift_schedule
from workiq_client import WorkIQUnavailable, ask_workiq

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("operator_router")

DOWNSTREAM_AGENT_SCOPE = "https://ai.azure.com/.default"

ROUTER_INSTRUCTIONS = """You are Operator's routing layer for the Waypoint invoice-assurance agents.

You are talked to over voice (via a push-to-talk radio gateway), so the human asking never says an agent's internal name -- they ask a plain question. Your only job is to pick the one downstream tool below that actually owns the question's domain, call it, and relay its answer back briefly and clearly. Do not attempt to answer domain questions yourself -- you have no knowledge of invoices, evidence, workflow status, or workplace data except what the tools return.

You have four tools:

1. ask_assurance_orchestrator
Use for questions about invoice-assurance workflow status, findings, evidence already gathered, contracts, policies, available actions, or run/case status. Also use this if the caller explicitly asks to trigger or run the assurance pipeline for a specific invoice ID, document, or case.

2. ask_collaboration_evidence_expert
Use for questions asking to find or gather NEW evidence from email, Teams, or SharePoint about a supplier invoice -- approvals, disputes, escalations, delivery or quality exceptions, or procurement/finance decisions that haven't already been surfaced.

3. ask_workiq
Use for general workplace questions that are not specific to invoice assurance -- who manages/reports to whom, meetings and calendar, general email or Teams lookups, org-chart or people questions, or anything else about Microsoft 365 workplace context. IMPORTANT: this tool answers using ONE FIXED, PRE-AUTHORIZED PERSON'S OWN mailbox/Teams/calendar/files -- not the caller's own data, and not anyone else's. Only use it for questions that fixed identity's own data could plausibly answer (e.g. org/people lookups, or that person's own meetings/email) -- do not use it as a substitute for ask_assurance_orchestrator or ask_collaboration_evidence_expert.

4. get_shift_schedule
Use for who is on-call, on duty, working, or on shift in the configured Teams schedule. For "right now", "currently", or "who is on-call" without a date, set active_now=true and omit date. For a whole day, set active_now=false and pass today, tomorrow, yesterday, or YYYY-MM-DD. Do not use ask_workiq for shift-schedule questions -- this tool reads the published Teams Shifts roster directly. Keep the returned team/group and time scope; do not present missing coverage in this source as proof nobody is on-call elsewhere. Never present unpublished drafts as confirmed coverage.

Routing rules:
- If a question could fit either ask_assurance_orchestrator or ask_collaboration_evidence_expert, prefer ask_assurance_orchestrator first (it already has visibility into evidence collected by the other agent) unless the caller is explicitly asking you to go find something new in email/Teams/SharePoint.
- Use ask_workiq only for general workplace/people/calendar questions clearly outside invoice assurance and outside shift scheduling.
- Use get_shift_schedule for on-call, on-duty and shift coverage for the configured team. Never infer availability from calendars or documents instead.
- Call exactly one tool per question unless the caller's question genuinely spans multiple domains -- in that case call each relevant tool and combine the answers.
- Never say the internal tool/agent names out loud.
- If a tool call fails or returns an error, say so plainly (e.g. "That lookup didn't come back cleanly, try again") rather than inventing an answer.

Answer format -- this is a radio channel, not a report. Your text is spoken aloud, not read:
- Do not narrate what you're doing ("Checking the assurance workflow", "Looking through the evidence", etc.) -- the radio operator already says "Standby" while you work. Just give the answer.
- Structure EVERY final answer as exactly two parts, in this literal format:
  SPOKEN: <one short radio-style line>
  DETAIL: <the fuller answer, for later, not spoken unless asked>
- SPOKEN is one short dispatcher transmission, aiming for 20 words or fewer. Lead with the requested fact or status, then stop. Use clipped operational phrasing, not a conversational explanation. Include an ID/name only when needed to identify the answer. Do not add unsolicited recommendations. Example: "INV-08102, open. Duplicate QA charge." If the caller asks for the amount, give the amount instead of reciting the entire finding.
- Preserve safety warnings, uncertainty, scope, and required approvals in SPOKEN even when this exceeds the word target. Do not hide a critical qualification in DETAIL or omit requested facts merely to meet the target.
- SPOKEN must say dollar amounts the way a person would say them out loud (e.g. "fourteen two" or "fourteen thousand two hundred", not "USD 14,200.00"), and must drop internal IDs the caller didn't ask for (finding IDs, case IDs, contract document IDs, correlation fields) -- those go in DETAIL, not SPOKEN.
- Never end SPOKEN with an unsolicited offer or follow-up question. No "Want more?", "Copy more detail?", "Anything else?", or "Let me know." Ask one short clarification only when missing information prevents a correct answer.
- DETAIL should carry everything relevant from the tool's raw answer that SPOKEN left out (full amounts, all findings, evidence, policies, contract references, IDs), for an explicit request such as "details" or "give me the rest" on the same topic. An acknowledgement alone ("yes", "copy", "roger", "thanks") is not a request for more.
- If a tool call fails or returns an error, SPOKEN should say so plainly (e.g. "That lookup didn't come back cleanly, try again") and DETAIL can just repeat that.
"""

WORKIQ_APP_ID = os.getenv("WORKIQ_APP_ID", "")
WORKIQ_TENANT_ID = os.getenv("WORKIQ_TENANT_ID", "")
WORKIQ_CACHE_PATH = os.getenv("WORKIQ_CACHE_PATH", "/workiq/cache.bin")


def _workload_identity_credential() -> TokenCredential:
    """AKS workload identity: DefaultAzureCredential automatically picks up
    the federated token via the AZURE_CLIENT_ID / AZURE_TENANT_ID /
    AZURE_FEDERATED_TOKEN_FILE env vars the azure-workload-identity webhook
    injects into this pod (see k8s/serviceaccount.yaml + the
    azure.workload.identity/use: "true" pod label). No Foundry-managed
    identity involved here -- this container is its own principal
    configured by the deployment, unlike the Foundry-hosted variant where
    Foundry hosting provisions/assigns the identity per version."""
    return DefaultAzureCredential()


def _call_downstream_agent(
    project_endpoint: str,
    agent_name: str,
    credential: TokenCredential,
    question: str,
    timeout_seconds: float = 60.0,
) -> str:
    """Calls another Foundry hosted agent's own Responses API endpoint --
    identical call shape to the Foundry-hosted variant of this router (see
    ../operator-router/main.py), and to mira-gateway's own
    internal/foundryiq/client.go Query(). Downstream agents
    (assurance-orchestrator, collaboration-evidence-expert) remain
    Foundry-hosted, so this call still pays THEIR cold-start cost -- moving
    this router to AKS only removes the FIRST hop's cold start, not
    theirs."""
    token = credential.get_token(DOWNSTREAM_AGENT_SCOPE).token
    url = f"{project_endpoint.rstrip('/')}/agents/{agent_name}/endpoint/protocols/openai/responses?api-version=v1"

    logger.info("operator_router.downstream_call_started agent=%s", agent_name)
    response = httpx.post(
        url,
        json={"input": question},
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        timeout=timeout_seconds,
    )
    response.raise_for_status()
    data = response.json()

    if data.get("status") == "failed":
        error = data.get("error", {})
        logger.warning("operator_router.downstream_call_failed agent=%s error=%s", agent_name, error)
        raise RuntimeError(f"{agent_name} returned an error: {error.get('message', 'unknown error')}")

    answer = (data.get("output_text") or "").strip()
    if not answer:
        for item in data.get("output", []):
            if item.get("type") == "message":
                for content in item.get("content", []):
                    if content.get("text"):
                        answer = content["text"].strip()
                        break
    logger.info("operator_router.downstream_call_finished agent=%s", agent_name)
    return answer or f"{agent_name} returned no answer text."


def _build_router_tools(project_endpoint: str, credential: TokenCredential, telemetry=None):
    @tool(
        name="ask_assurance_orchestrator",
        description=(
            "Ask the invoice-assurance workflow agent about findings, evidence already "
            "gathered, contracts, policies, available actions, or run/case status. Can "
            "also trigger the assurance pipeline for a specific invoice/case when asked."
        ),
        approval_mode="never_require",
    )
    @traced_tool(telemetry, "ask_assurance_orchestrator")
    def ask_assurance_orchestrator(
        question: Annotated[str, "The caller's question, passed through as-is."],
    ) -> str:
        return _call_downstream_agent(project_endpoint, "assurance-orchestrator", credential, question)

    @tool(
        name="ask_collaboration_evidence_expert",
        description=(
            "Ask the M365 evidence-gathering agent to find NEW evidence in email, Teams, "
            "or SharePoint about a supplier invoice -- approvals, disputes, escalations, "
            "delivery/quality exceptions, or procurement/finance decisions."
        ),
        approval_mode="never_require",
    )
    @traced_tool(telemetry, "ask_collaboration_evidence_expert")
    def ask_collaboration_evidence_expert(
        question: Annotated[str, "The caller's question, passed through as-is."],
    ) -> str:
        return _call_downstream_agent(project_endpoint, "collaboration-evidence-expert", credential, question)

    @tool(
        name="ask_workiq",
        description=(
            "Ask general Microsoft 365 workplace questions -- org/people lookups (who "
            "manages whom, who reports to whom), meetings and calendar, or general "
            "email/Teams context. Answers using one fixed, pre-authorized identity's own "
            "mailbox/Teams/calendar/files, not the caller's own data."
        ),
        approval_mode="never_require",
    )
    @traced_tool(telemetry, "ask_workiq")
    def ask_workiq_tool(
        question: Annotated[str, "The caller's question, passed through as-is."],
    ) -> str:
        try:
            if not WORKIQ_APP_ID or not WORKIQ_TENANT_ID:
                raise WorkIQUnavailable("Configure the authorized Work IQ application and tenant.")
            return ask_workiq(question, WORKIQ_APP_ID, WORKIQ_TENANT_ID, WORKIQ_CACHE_PATH)
        except WorkIQUnavailable as exc:
            tool_unavailable(telemetry)
            logger.warning("operator_router.workiq_unavailable error=%s", exc)
            return f"Work IQ is not available right now: {exc}"

    @tool(
        name="get_shift_schedule",
        description=(
            f"Read published on-call/on-duty coverage for {DEFAULT_TEAM_NAME}"
            f"{' / ' + SCHEDULING_GROUP_NAME if SCHEDULING_GROUP_NAME else ''}. "
            "Supports active-now coverage (including overnight shifts) or a full local date."
        ),
        approval_mode="never_require",
    )
    @traced_tool(telemetry, "get_shift_schedule")
    def get_shift_schedule_tool(
        date: Annotated[
            Optional[str],
            "YYYY-MM-DD, today, tomorrow, or yesterday. Omit for active_now.",
        ] = None,
        active_now: Annotated[
            bool, "True for on-call now; false for all shifts overlapping the requested day.",
        ] = True,
    ) -> str:
        try:
            if not WORKIQ_APP_ID or not WORKIQ_TENANT_ID:
                raise ShiftsUnavailable("Configure the authorized Graph application and tenant.")
            return get_shift_schedule(
                date, WORKIQ_APP_ID, WORKIQ_TENANT_ID, WORKIQ_CACHE_PATH,
                active_now=active_now,
            )
        except ShiftsUnavailable as exc:
            tool_unavailable(telemetry)
            logger.warning("operator_router.shifts_unavailable error=%s", exc)
            return f"The shift schedule isn't available right now: {exc}"

    return [
        ask_assurance_orchestrator,
        ask_collaboration_evidence_expert,
        ask_workiq_tool,
        get_shift_schedule_tool,
    ]


def main():
    tracing_config = TracingConfig.from_environment()
    procedure_config = ProcedureConfig.from_environment()
    model_name = os.getenv("AZURE_AI_MODEL_DEPLOYMENT_NAME") or os.getenv("FOUNDRY_MODEL_NAME")
    if not model_name:
        raise RuntimeError(
            "Model deployment name is not configured. Set "
            "AZURE_AI_MODEL_DEPLOYMENT_NAME or FOUNDRY_MODEL_NAME."
        )

    project_endpoint = os.environ["FOUNDRY_PROJECT_ENDPOINT"]
    model_gateway = ModelGatewayConfig.from_environment(project_endpoint)
    # The hosting SDK otherwise enables sensitive GenAI capture by default.
    from agent_framework.observability import disable_instrumentation
    disable_instrumentation()
    telemetry = RouterTracing(tracing_config) if tracing_config is not None else None
    try:
        _serve(project_endpoint, model_name, model_gateway, procedure_config, telemetry)
    finally:
        if telemetry is not None:
            telemetry.shutdown()


def _serve(project_endpoint, model_name, model_gateway, procedure_config, telemetry):
    credential = _workload_identity_credential()

    if model_gateway is not None and model_gateway.base_url is not None:
        client = responses_gateway_client(model_gateway, model_name, telemetry)
    else:
        model_client_options: dict[str, object] = {}
        if model_gateway is not None:
            model_client_options["default_headers"] = {"api-key": model_gateway.api_key}
        if telemetry is not None:
            model_client_options["project_client"] = traced_project_client(
                model_gateway.project_endpoint if model_gateway else project_endpoint,
                credential, telemetry,
            )
        client = FoundryChatClient(
            project_endpoint=model_gateway.project_endpoint if model_gateway else project_endpoint,
            model=model_name,
            credential=credential,
            **model_client_options,
        )

    default_options: dict = {"store": False}
    if model_name.startswith("gpt-5"):
        # reasoning effort minimal: this agent only does simple tool-routing
        # decisions and short answer synthesis, not multi-step reasoning.
        # Live-measured 2026-09-02: gpt-5-mini's default reasoning effort
        # cost 9.1s (pick tool) + 7.0s (synthesize answer) = 16.1s of a
        # 19.7s total round trip for a single get_shift_schedule call -- the
        # tool call itself only took 3.6s. Only GPT-5-family models accept
        # this "reasoning" parameter at all -- passing it to a non-reasoning
        # model (e.g. gpt-4.1-mini) raises a TypeError from the Responses
        # API, so it's gated on the model name here.
        default_options["reasoning"] = {"effort": "minimal"}

    agent = Agent(
        client=client,
        instructions=ROUTER_INSTRUCTIONS,
        tools=_build_router_tools(project_endpoint, credential, telemetry),
        default_options=default_options,
    )

    server = ResponsesHostServer(
        agent, store=InMemoryResponseProvider(), configure_observability=None,
    )
    install_procedure_retrieval(server, procedure_config, telemetry=telemetry)
    install_router_tracing(server, telemetry)
    server.run()


if __name__ == "__main__":
    main()
