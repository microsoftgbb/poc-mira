"""Explicit model gateway configuration and a model-only Responses adapter."""

from __future__ import annotations

import ipaddress
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import SplitResult, urlsplit


class ModelGatewayInvalid(ValueError):
    """Invalid explicit gateway configuration must not fall back to direct Foundry."""


def _https_endpoint(value: str, setting: str) -> SplitResult:
    if (
        not isinstance(value, str) or not 1 <= len(value) <= 2048
        or any(not 33 <= ord(char) <= 126 for char in value)
        or any(char in value for char in ("\\", "?", "#", "%"))
    ):
        raise ModelGatewayInvalid(f"{setting} must be a canonical HTTPS endpoint")
    try:
        parsed = urlsplit(value)
        host = parsed.hostname
        port = parsed.port
        if (
            parsed.scheme != "https" or not host
            or parsed.username is not None or parsed.password is not None
            or (port is not None and not 1 <= port <= 65535)
            or parsed.netloc.endswith(":")
        ):
            raise ValueError
        try:
            ipaddress.ip_address(host)
        except ValueError:
            if len(host) > 253 or any(
                not re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", label)
                for label in host.split(".")
            ):
                raise ValueError
        if "//" in parsed.path or any(
            segment in (".", "..") for segment in parsed.path.split("/")
        ):
            raise ValueError
    except ValueError:
        raise ModelGatewayInvalid(
            f"{setting} must be a canonical HTTPS endpoint"
        ) from None
    return parsed


@dataclass(frozen=True)
class ModelGatewayConfig:
    project_endpoint: str | None
    api_key: str = field(repr=False)
    base_url: str | None = None

    @classmethod
    def from_environment(
        cls, original_project_endpoint: str, environment: Mapping[str, str] | None = None,
    ) -> ModelGatewayConfig | None:
        environment = os.environ if environment is None else environment
        endpoint = environment.get("FOUNDRY_MODEL_GATEWAY_ENDPOINT")
        base_url = environment.get("FOUNDRY_MODEL_GATEWAY_BASE_URL")
        api_key = environment.get("FOUNDRY_MODEL_GATEWAY_API_KEY")
        if endpoint is None and base_url is None and api_key is None:
            return None
        if endpoint is not None and base_url is not None:
            raise ModelGatewayInvalid(
                "FOUNDRY_MODEL_GATEWAY_ENDPOINT and FOUNDRY_MODEL_GATEWAY_BASE_URL "
                "are mutually exclusive"
            )
        if (endpoint is None and base_url is None) or api_key is None:
            raise ModelGatewayInvalid(
                "Supply exactly one of FOUNDRY_MODEL_GATEWAY_ENDPOINT or "
                "FOUNDRY_MODEL_GATEWAY_BASE_URL together with FOUNDRY_MODEL_GATEWAY_API_KEY"
            )
        if (
            not isinstance(api_key, str) or not 1 <= len(api_key) <= 512
            or any(not 33 <= ord(char) <= 126 for char in api_key)
        ):
            raise ModelGatewayInvalid(
                "FOUNDRY_MODEL_GATEWAY_API_KEY must be a nonempty header-safe value"
            )
        original = _https_endpoint(original_project_endpoint, "FOUNDRY_PROJECT_ENDPOINT")
        original_path = original.path.rstrip("/")
        if base_url is not None:
            gateway = _https_endpoint(base_url, "FOUNDRY_MODEL_GATEWAY_BASE_URL")
            if (
                not re.fullmatch(r"/api/projects/[A-Za-z0-9][A-Za-z0-9._~-]*", original_path)
                or gateway.path.rstrip("/") != "/default/models/openai/v1"
                or gateway.port not in (None, 443)
                or not re.fullmatch(
                    r"[a-z0-9][a-z0-9-]*\.azure-api\.net",
                    gateway.netloc.removesuffix(":443"),
                )
            ):
                raise ModelGatewayInvalid(
                    "FOUNDRY_MODEL_GATEWAY_BASE_URL must use a canonical azure-api.net "
                    "hostname and /default/models/openai/v1; keep the original Foundry project"
                )
            return cls(None, api_key, base_url.rstrip("/"))
        gateway = _https_endpoint(endpoint, "FOUNDRY_MODEL_GATEWAY_ENDPOINT")
        gateway_path = gateway.path.rstrip("/")
        if (
            not re.fullmatch(r"/api/projects/[A-Za-z0-9][A-Za-z0-9._~-]*", original_path)
            or gateway_path.count("/api/projects/") != 1
            or not gateway_path.endswith(original_path)
            or any(
                not re.fullmatch(r"[A-Za-z0-9._~-]+", segment)
                for segment in gateway_path.split("/")[1:]
            )
        ):
            raise ModelGatewayInvalid(
                "FOUNDRY_MODEL_GATEWAY_ENDPOINT must retain the original /api/projects/"
                " project identity after its gateway API prefix"
            )
        return cls(endpoint.rstrip("/"), api_key)


def responses_gateway_client(config: ModelGatewayConfig, model: str, telemetry=None):
    """Use the installed framework's Responses client, never a Foundry project alias."""
    from agent_framework.openai import OpenAIChatClient
    from openai import AsyncOpenAI
    from router_tracing import model_http_client

    if config.base_url is None or config.project_endpoint is not None:
        raise ModelGatewayInvalid("Responses adapter requires model-only base URL configuration")
    # Inject auth at the bounded transport, not in serializable framework settings.
    # An explicit AsyncOpenAI bypasses the framework's Azure/env routing heuristics.
    sdk = AsyncOpenAI(
        base_url=config.base_url + "/",
        api_key="model-gateway-transport-auth",
        organization="", project="", max_retries=0,
        http_client=model_http_client(config.base_url, telemetry, api_key=config.api_key),
    )
    return OpenAIChatClient(model=model, async_client=sdk)
