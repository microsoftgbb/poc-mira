"""Fail-closed checks for the manually activated publication workflow; offline."""

from __future__ import annotations

import re
from collections.abc import Mapping
from uuid import UUID


def authorize(env: Mapping[str, str]) -> None:
    if (
        env.get("GITHUB_EVENT_NAME") != "workflow_dispatch"
        or env.get("PROCEDURE_PUBLISHING_ENABLED") != "true"
        or env.get("CONFIRM_PUBLICATION") != "true"
        or env.get("GITHUB_REF_PROTECTED") != "true"
    ):
        raise ValueError("Manual activation and a protected default branch are required")
    branch = env.get("DEFAULT_BRANCH", "")
    if not branch or env.get("GITHUB_REF") != f"refs/heads/{branch}":
        raise ValueError("Publication is restricted to the default branch")
    for key in ("AZURE_CLIENT_ID", "AZURE_TENANT_ID"):
        try:
            if UUID(env.get(key, "")).int == 0:
                raise ValueError
        except ValueError:
            raise ValueError("Explicit nonzero OIDC client and tenant IDs are required") from None
    for key in ("SOURCE", "ORGANIZATION"):
        if not env.get(key, "").strip():
            raise ValueError("Explicit procedure namespaces are required")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]", env.get("PROCEDURE_REDIS_HOST", "")):
        raise ValueError("An explicit Redis hostname without scheme or port is required")
    generation = env.get("EXPECTED_GENERATION", "")
    if not re.fullmatch(r"0|[1-9][0-9]{0,15}", generation):
        raise ValueError("Reviewed generation must be a nonnegative integer")
    if not re.fullmatch(r"[a-f0-9]{64}", env.get("RELEASE_REVISION", "")):
        raise ValueError("Reviewed lowercase SHA256 revision is required")


def require_operator(root) -> None:
    router = root / "services/operator-agent/src/operator-router-aks"
    for relative in (
        "procedure_corpus.py", "procedure_release.py", "procedure_publisher.py",
        "procedure_redis.py", "procedure_publisher_auth.py",
        "tools/procedure_release.py", "requirements-distribution.txt",
    ):
        if not (router / relative).is_file():
            raise ValueError("Install the operator procedure-distribution contribution first")
