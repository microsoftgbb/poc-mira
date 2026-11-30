"""Optional Redis transport. Runtime methods are read-only; publisher is separate."""

from __future__ import annotations

import asyncio
import ipaddress
import os
import re
import socket
import threading
from dataclasses import dataclass

from procedure_corpus import CorpusInvalid
from procedure_release import (
    MAX_CONTROL_BYTES, MAX_RELEASE_BYTES, Control, Keys, validate_control,
)


class StoreUnavailable(Exception):
    """Connectivity/authentication failure; an existing lease may remain usable."""


class InvalidControlObservation(CorpusInvalid):
    """Authority rejection with schema-validated control observations attached."""

    def __init__(self, controls: tuple[Control, ...]):
        super().__init__("Observed Redis control authority is invalid")
        self.controls = controls


class UnavailableControlObservation(StoreUnavailable):
    """Incomplete authority check that still observed schema-valid control JSON."""

    def __init__(self, controls: tuple[Control, ...]):
        super().__init__("Observed Redis control could not be fully checked")
        self.controls = controls


@dataclass(frozen=True)
class RedisConfig:
    host: str
    port: int = 10000
    local_test: bool = False
    identity: str = "workload"
    poll_seconds: float = 30
    max_stale_seconds: float = 300
    socket_timeout: float = 3
    cluster: bool = False

    def __post_init__(self):
        if (
            not isinstance(self.host, str)
            or not re.fullmatch(r"[a-zA-Z0-9.:-]{1,253}", self.host)
            or not 1 <= self.port <= 65535
            or self.identity not in ("workload", "managed")
            or not 1 <= self.poll_seconds <= 300
            or not 1 <= self.max_stale_seconds <= 3600
            or not 0.1 <= self.socket_timeout <= 10
        ):
            raise CorpusInvalid("Invalid Redis configuration")
        if self.local_test:
            try:
                loopback = ipaddress.ip_address(self.host).is_loopback
            except ValueError:
                loopback = False
            if not loopback:
                raise CorpusInvalid("Unauthenticated testing requires a literal loopback address")

    @classmethod
    def from_environment(cls):
        local = os.getenv("PROCEDURE_REDIS_LOCAL_TEST", "false")
        cluster = os.getenv("PROCEDURE_REDIS_CLUSTER", "false")
        if local not in ("true", "false") or cluster not in ("true", "false"):
            raise CorpusInvalid("Redis boolean flags must be true or false")
        return cls(
            host=os.environ["PROCEDURE_REDIS_HOST"],
            port=int(os.getenv("PROCEDURE_REDIS_PORT", "10000")),
            local_test=local == "true",
            identity=os.getenv("PROCEDURE_REDIS_IDENTITY", "workload"),
            poll_seconds=float(os.getenv("PROCEDURE_REDIS_POLL_SECONDS", "30")),
            max_stale_seconds=float(os.getenv("PROCEDURE_REDIS_MAX_STALE_SECONDS", "300")),
            socket_timeout=float(os.getenv("PROCEDURE_REDIS_SOCKET_TIMEOUT_SECONDS", "3")),
            cluster=cluster == "true",
        )


def create_client(config: RedisConfig, *, github_oidc: bool = False):
    # No cloud import, discovery, token request or connection in bundled/disabled mode.
    from redis import Redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    provider = None
    if github_oidc:
        if config.local_test:
            raise CorpusInvalid("GitHub federation cannot use unauthenticated local-test mode")
        from procedure_publisher_auth import create_github_provider
        provider = create_github_provider(config.socket_timeout)
    elif not config.local_test:
        from redis.auth.token_manager import RetryPolicy, TokenManagerConfig
        from redis_entraid.cred_provider import create_from_default_azure_credential

        provider = create_from_default_azure_credential(
            ("https://redis.azure.com/.default",),
            app_kwargs={
                "exclude_environment_credential": True,
                "exclude_workload_identity_credential": config.identity != "workload",
                "exclude_managed_identity_credential": config.identity != "managed",
                "exclude_shared_token_cache_credential": True,
                "exclude_visual_studio_code_credential": True,
                "exclude_cli_credential": True,
                "exclude_powershell_credential": True,
                "exclude_developer_cli_credential": True,
                "exclude_interactive_browser_credential": True,
                "exclude_broker_credential": True,
                "managed_identity_client_id": os.getenv("AZURE_CLIENT_ID"),
                "connection_timeout": config.socket_timeout,
                "read_timeout": config.socket_timeout,
                "retry_total": 0,
            },
            token_manager_config=TokenManagerConfig(
                .7, 0, int(config.socket_timeout * 1000), RetryPolicy(0, 0),
            ),
        )
    options = dict(
        host=config.host, port=config.port, decode_responses=False,
        socket_connect_timeout=config.socket_timeout, socket_timeout=config.socket_timeout,
        retry=Retry(NoBackoff(), 0), max_connections=2, protocol=3,
        health_check_interval=30,
    )
    if provider is not None:
        options.update(
            ssl=True, ssl_cert_reqs="required", ssl_check_hostname=True,
            credential_provider=provider,
        )
    try:
        if config.cluster:
            client = _create_cluster_client(options, provider)
        else:
            client = Redis(**options)
        return client, provider
    except Exception:
        close_client(None, provider)
        raise


def _tls_seed_address_remap(seed_host: str, *, resolve=None):
    resolver = resolve or socket.getaddrinfo

    def remap(address):
        host, port = address
        try:
            advertised_ip = ipaddress.ip_address(host)
        except ValueError:
            return address
        try:
            answers = resolver(seed_host, None, type=socket.SOCK_STREAM)
            seed_addresses = {
                ipaddress.ip_address(answer[4][0])
                for answer in answers if answer[0] in (socket.AF_INET, socket.AF_INET6)
            }
        except OSError:
            raise StoreUnavailable("TLS seed DNS resolution unavailable") from None
        if not seed_addresses:
            raise StoreUnavailable("TLS seed DNS resolution returned no usable addresses")
        # Resolve on every topology callback, never retain an earlier DNS allowlist.
        # Only the configured seed's own addresses may borrow its TLS hostname.
        return (seed_host, port) if advertised_ip in seed_addresses else address

    return remap


def _create_cluster_client(options, provider):
    from redis import RedisCluster
    from redis.event import AfterPooledConnectionsInstantiationEvent, EventDispatcher

    class ClusterRenewalEvents(EventDispatcher):
        def __init__(self):
            super().__init__()
            self.client = None
            self.initial_pools = set()
            self.lock = threading.RLock()

        def dispatch(self, event):
            super().dispatch(event)
            if (
                provider is not None
                and isinstance(event, AfterPooledConnectionsInstantiationEvent)
                and event.credential_provider is provider
            ):
                # redis-py 8.1 may emit only newly created pools (even none)
                # during topology rediscovery. Its default listener replaces
                # the previous pool list. Always renew the full current topology.
                with self.lock:
                    if self.client is None:
                        self.initial_pools.update(event.connection_pools)
                provider.on_next(self.renew)

        def renew(self, token):
            with self.lock:
                pools = list(self.initial_pools) if self.client is None else [
                    node.redis_connection.connection_pool
                    for node in self.client.get_nodes()
                    if node.redis_connection is not None
                ]
            for pool in pools:
                pool.re_auth_callback(token)

        def bind(self, client):
            with self.lock:
                self.client = client
                self.initial_pools.clear()

    events = ClusterRenewalEvents()
    topology_options = {}
    if options.get("ssl") is True:
        topology_options["address_remap"] = _tls_seed_address_remap(options["host"])
    client = RedisCluster(
        **options, require_full_coverage=False, dynamic_startup_nodes=False,
        load_balancing_strategy=None, event_dispatcher=events, **topology_options,
    )
    events.bind(client)
    return client


def close_client(client, provider) -> None:
    if client is not None:
        client.close()
        if hasattr(client, "connection_pool"):
            client.connection_pool.disconnect()
    if provider is not None:
        # redis-entraid 1.2.1 has no public close; redis 8.1's token manager
        # cancels timers but doesn't stop its privately-created daemon event loop.
        # Keep this compatibility shim pinned and covered by lifecycle tests.
        manager = provider._token_mgr
        timer = manager._init_timer
        loop = timer._loop if timer is not None else None
        manager.stop()
        if loop is not None and loop.is_running():
            async def owner():
                return threading.current_thread()
            thread = asyncio.run_coroutine_threadsafe(owner(), loop).result(timeout=10)
            loop.call_soon_threadsafe(loop.stop)
            thread.join(timeout=10)
            if not thread.is_alive():
                loop.close()
        provider._idp._app.close()


class RedisStore:
    """Separate read/subscription pools and renewable providers; never writes Redis."""

    def __init__(self, client, keys: Keys, provider=None, subscription_factory=None):
        self.client, self.keys, self.provider = client, keys, provider
        self.subscription = None
        self._subscription_factory = subscription_factory
        self._subscription_client = None
        self._subscription_provider = None

    @classmethod
    def connect(cls, config: RedisConfig, keys: Keys):
        client, provider = create_client(config)
        return cls(client, keys, provider, subscription_factory=lambda: create_client(config))

    def _read(self, key, limit):
        # GETRANGE bounds bytes even if an administrator writes a gigantic value.
        try:
            raw = self.client.getrange(key, 0, limit)
        except Exception as exc:
            self._raise_transport(exc)
        if not raw or len(raw) > limit:
            raise CorpusInvalid("Missing or oversized Redis value")
        return raw

    @staticmethod
    def _raise_transport(exc):
        # WRONGTYPE and other Redis command errors indicate broken authority,
        # not a connectivity outage eligible for last-known-good service.
        from redis.exceptions import ConnectionError, TimeoutError
        if isinstance(exc, (ConnectionError, TimeoutError)):
            raise StoreUnavailable("Redis transport unavailable") from None
        raise CorpusInvalid("Redis authority read rejected") from None

    def _ledger_member(self, member):
        try:
            return self.client.sismember(self.keys.revoked, member)
        except Exception as exc:
            self._raise_transport(exc)

    def control(self) -> Control:
        raw = self._read(self.keys.active, MAX_CONTROL_BYTES)
        control = validate_control(raw)
        observed = [control]
        try:
            if control.status != "active":
                raise CorpusInvalid("Selected release withdrawn")
            if not self._ledger_member("__initialized__"):
                raise CorpusInvalid("Revocation ledger missing")
            if self._ledger_member(control.revision):
                raise CorpusInvalid("Selected release revoked")
            again = self._read(self.keys.active, MAX_CONTROL_BYTES)
            observed.append(validate_control(again))
            if raw != again:
                raise CorpusInvalid("Active control changed during validation")
            return control
        except StoreUnavailable:
            raise UnavailableControlObservation(tuple(observed)) from None
        except CorpusInvalid:
            raise InvalidControlObservation(tuple(observed)) from None

    def release(self, revision: str) -> bytes:
        return self._read(self.keys.release(revision), MAX_RELEASE_BYTES)

    def subscribe(self):
        self.reset_subscription()
        try:
            client = self.client
            if self._subscription_factory is not None:
                # The official provider has one on_next listener. RESP3 Pub/Sub
                # registers its own AUTH listener, so sharing it would replace
                # the cluster-wide data-pool renewal callback.
                client, self._subscription_provider = self._subscription_factory()
                self._subscription_client = client
            self.subscription = client.pubsub(ignore_subscribe_messages=True)
            self.subscription.subscribe(self.keys.channel)
        except Exception:
            self.reset_subscription()
            raise

    def notice(self, timeout: float):
        if self.subscription is None:
            raise StoreUnavailable("Subscription disconnected")
        message = self.subscription.get_message(timeout=timeout)
        if message is None:
            return None
        # Never return payload content to logging or interpret it as authority.
        raw = message.get("data")
        return (
            raw if isinstance(raw, bytes) and len(raw) == 64
            and re.fullmatch(b"[0-9a-f]{64}", raw) else b""
        )

    def reset_subscription(self):
        if self.subscription is not None:
            self.subscription.close()
            self.subscription = None
        if self._subscription_client is not None:
            close_client(self._subscription_client, self._subscription_provider)
            self._subscription_client = self._subscription_provider = None

    def close(self):
        self.reset_subscription()
        close_client(self.client, self.provider)
