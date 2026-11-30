"""Explicit GitHub Actions federation for the publisher, never runtime fallback."""

from __future__ import annotations

import os
import re
import urllib.parse
import urllib.request
from uuid import UUID

from procedure_corpus import CorpusInvalid, read_json_bytes

MAX_ASSERTION_RESPONSE_BYTES = 16_384


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        # Never forward the runner's request authorization to a redirect target.
        return None


def github_assertion_callback(timeout: float):
    if os.getenv("GITHUB_ACTIONS") != "true":
        raise CorpusInvalid("GitHub federation requires an explicit GitHub Actions job")
    endpoint = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    authorization = os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]
    parsed = urllib.parse.urlsplit(endpoint)
    host = parsed.hostname or ""
    if (
        len(endpoint) > 4096 or parsed.scheme != "https" or parsed.port not in (None, 443)
        or parsed.username or parsed.password or parsed.fragment
        or not re.fullmatch(r"[a-z0-9.-]+\.actions\.githubusercontent\.com", host)
        or not authorization or len(authorization) > 16384
        or any(ord(c) < 32 for c in authorization)
    ):
        raise CorpusInvalid("Invalid GitHub federation endpoint or request authorization")
    query = [
        (key, value) for key, value in urllib.parse.parse_qsl(parsed.query)
        if key != "audience"
    ]
    query.append(("audience", "api://AzureADTokenExchange"))
    url = urllib.parse.urlunsplit(parsed._replace(query=urllib.parse.urlencode(query)))
    opener = urllib.request.build_opener(NoRedirect())

    def assertion():
        try:
            request = urllib.request.Request(
                url, headers={"Authorization": "Bearer " + authorization},
            )
            with opener.open(request, timeout=timeout) as response:
                raw = response.read(MAX_ASSERTION_RESPONSE_BYTES + 1)
            if len(raw) > MAX_ASSERTION_RESPONSE_BYTES:
                raise CorpusInvalid("Federation response exceeds size limit")
            value = read_json_bytes(raw).get("value")
            if not isinstance(value, str) or not re.fullmatch(
                r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", value,
            ):
                raise CorpusInvalid("Invalid federation assertion")
            return value
        except Exception:
            # Do not propagate request URLs, authorization headers, or assertions.
            raise CorpusInvalid("GitHub assertion acquisition failed") from None

    return assertion


def create_github_provider(timeout: float):
    from azure.identity import ClientAssertionCredential
    from redis.auth.token_manager import RetryPolicy, TokenManagerConfig
    from redis_entraid.cred_provider import EntraIdCredentialsProvider
    from redis_entraid.identity_provider import DefaultAzureCredentialProvider

    client_id, tenant_id = os.environ["AZURE_CLIENT_ID"], os.environ["AZURE_TENANT_ID"]
    UUID(client_id)
    UUID(tenant_id)
    credential = ClientAssertionCredential(
        tenant_id, client_id, github_assertion_callback(timeout),
        connection_timeout=timeout, read_timeout=timeout, retry_total=0,
    )
    # The official identity-provider adapter accepts Azure TokenCredential's
    # get_token/close interface; token refresh remains owned by redis-entraid.
    identity_provider = DefaultAzureCredentialProvider(
        credential, ("https://redis.azure.com/.default",),
    )
    return EntraIdCredentialsProvider(
        identity_provider, TokenManagerConfig(.7, 0, int(timeout * 1000), RetryPolicy(0, 0)),
    )
