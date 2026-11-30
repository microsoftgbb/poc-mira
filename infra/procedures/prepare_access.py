#!/usr/bin/env python3
"""Create reviewable, namespace-scoped ARM parameters without contacting Azure."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

ROUTER = (
    Path(__file__).resolve().parents[2]
    / "services/operator-agent/src/operator-router-aks"
)
sys.path.insert(0, str(ROUTER))

from procedure_release import Keys


def access_strings(source: str, organization: str) -> tuple[str, str]:
    prefix = Keys(source, organization).prefix
    connection = (
        "-@all resetkeys resetchannels +auth +hello +ping +client|setinfo "
        "+cluster|slots +command"
    )
    keys = f"~{prefix}active ~{prefix}revoked ~{prefix}release:*"
    channel = f"&{prefix}events"
    reader = (
        f"{connection} +getrange +sismember +subscribe +unsubscribe {keys} {channel}"
    )
    publisher = (
        f"{connection} +getrange +get +strlen +type +sismember +sadd +set +time "
        f"+eval +publish {keys} ~{prefix}events {channel}"
    )
    return reader, publisher


def parameters(
    *,
    source: str,
    organization: str,
    cache: str,
    runtime_object_id: str,
    publisher_identity: str,
    location: str,
    github_repository: str,
    github_environment: str,
    enable_github_publisher: bool = False,
    publisher_aks_issuer: str = "",
    publisher_aks_subject: str = (
        "system:serviceaccount:operator-router-aks:procedure-publisher"
    ),
) -> dict:
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9-]{0,59}", cache):
        raise ValueError("Invalid cache name")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{2,127}", publisher_identity):
        raise ValueError("Invalid publisher identity name")
    runtime_id = UUID(runtime_object_id)
    if runtime_id.int == 0:
        raise ValueError("A real runtime principal ID is required")
    if not re.fullmatch(r"[a-z0-9]+", location):
        raise ValueError("Use an Azure region identifier, not a display name")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+", github_repository):
        raise ValueError("Use owner/repository for GitHub")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,100}", github_environment):
        raise ValueError("Use a simple protected GitHub environment name")
    if not enable_github_publisher and not publisher_aks_issuer:
        raise ValueError("At least one explicit publisher federation is required")
    if publisher_aks_issuer:
        issuer = urlsplit(publisher_aks_issuer)
        if (
            issuer.scheme != "https"
            or not issuer.hostname
            or not issuer.hostname.endswith(".oic.prod-aks.azure.com")
            or issuer.netloc != issuer.hostname
            or issuer.query
            or issuer.fragment
            or not re.fullmatch(r"/[a-f0-9-]{36}/[a-f0-9-]{36}/", issuer.path)
            or not re.fullmatch(
                r"system:serviceaccount:[a-z0-9][a-z0-9-]*:[a-z0-9][a-z0-9-]*",
                publisher_aks_subject,
            )
            or publisher_aks_subject == (
                "system:serviceaccount:operator-router-aks:operator-router"
            )
        ):
            raise ValueError("Use an exact AKS issuer and a separate publisher service account")
    reader, publisher = access_strings(source, organization)
    values = {
        "cacheName": cache,
        "runtimeObjectId": str(runtime_id),
        "publisherIdentityName": publisher_identity,
        "location": location,
        "githubRepository": github_repository,
        "githubEnvironment": github_environment,
        "enableGitHubPublisher": enable_github_publisher,
        "publisherAksIssuer": publisher_aks_issuer,
        "publisherAksSubject": publisher_aks_subject,
        "runtimeAccessString": reader,
        "publisherAccessString": publisher,
    }
    return {
        "$schema": (
            "https://schema.management.azure.com/schemas/"
            "2019-04-01/deploymentParameters.json#"
        ),
        "contentVersion": "1.0.0.0",
        "parameters": {key: {"value": value} for key, value in values.items()},
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "source", "organization", "cache", "runtime-object-id",
        "publisher-identity", "location", "github-repository", "output",
    ):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--github-environment", default="procedure-content-production")
    parser.add_argument("--enable-github-publisher", action="store_true")
    parser.add_argument("--publisher-aks-issuer", default="")
    parser.add_argument(
        "--publisher-aks-subject",
        default="system:serviceaccount:operator-router-aks:procedure-publisher",
    )
    args = vars(parser.parse_args())
    output = Path(args.pop("output"))
    try:
        result = parameters(**args)
        with output.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(result, indent=2) + "\n")
    except (ValueError, OSError) as error:
        parser.exit(1, f"Cannot prepare access parameters: {error}\n")
    print(f"Wrote {output}; review before any deployment. No Azure calls were made.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
