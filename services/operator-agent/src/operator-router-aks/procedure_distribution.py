"""Network-free queries over atomically activated, background-hydrated snapshots."""

from __future__ import annotations

import random
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from procedure_corpus import (
    NOTICE, CorpusInvalid, normalize_question, read_asset, read_json_bytes, revision,
    validate_curation,
)
from procedure_redis import (
    InvalidControlObservation, RedisConfig, RedisStore, StoreUnavailable,
    UnavailableControlObservation,
)
from procedure_release import Control, Keys, Release, validate_release
from procedure_retrieval import MAX_QUESTION_CHARS, ProcedureRetriever, SectionIndex


def utcnow():
    return datetime.now(timezone.utc)


class MemoryRetriever(ProcedureRetriever):
    """Reuse existing whole-section retrieval/formatting, never its disk loader."""

    def __init__(self, config, release: Release, *, clock):
        self.config = config
        self.curation = release.curation
        self._curation_revision = revision(self.curation)
        self._clock = clock
        self._lock = threading.RLock()
        self.cache = OrderedDict()
        self._index = SectionIndex(release.corpus)
        self._questions = {
            normalize_question(q): topic
            for topic in self.curation["topics"] for q in topic["questions"]
        }

    def _load_current(self):
        if self._index is None:
            raise CorpusInvalid("Snapshot is unavailable")
        return self._index


@dataclass(frozen=True)
class Snapshot:
    release: Release
    retriever: MemoryRetriever
    activated_at: str


class DistributedRetriever:
    def __init__(
        self, config, redis_config: RedisConfig, *, clock=time.monotonic,
        wall_clock=utcnow, store_factory=None, thread_factory=threading.Thread,
        jitter=random.uniform,
    ):
        self.config, self.redis_config = config, redis_config
        self._clock, self._wall_clock = clock, wall_clock
        self._lock = threading.RLock()
        self._reconcile_lock = threading.Lock()
        self._snapshot = None
        self._control = None
        self._observed_control = None
        self._conflicted_generation = None
        self._last_success = None
        self._last_success_at = None
        self._last_error = "not_hydrated"
        self._allowed = False
        self._aliases = set()
        # This reviewed catalog reserves legacy route ownership even on cold
        # Redis failure. It never supplies corpus evidence or a fallback index.
        curation = validate_curation(read_json_bytes(read_asset(config.curation_path)))
        if (
            curation["source_namespace"] != config.source_namespace
            or curation["organization_namespace"] != config.organization_namespace
        ):
            raise CorpusInvalid("Alias ownership catalog namespace mismatch")
        self._aliases.update(
            normalize_question(q) for t in curation["topics"] for q in t["questions"]
        )
        keys = Keys(config.source_namespace, config.organization_namespace)
        self._store_factory = store_factory or (lambda: RedisStore.connect(redis_config, keys))
        self._thread_factory = thread_factory
        self._jitter = jitter
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        with self._lock:
            if self._thread is not None:
                return
            self._stop.clear()
            self._thread = self._thread_factory(
                target=self._run, name="procedure-corpus-hydrator", daemon=True,
            )
            self._thread.start()

    def stop(self):
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=60)
            if thread.is_alive():
                raise RuntimeError("Procedure hydration worker did not stop within deadline")
        with self._lock:
            self._thread = None
            self._allowed = False
            self._last_error = "stopped"

    def _fail(self, error: str, *, disable: bool):
        with self._lock:
            self._last_error = error
            if disable:
                self._allowed = False
                if self._snapshot is not None:
                    with self._snapshot.retriever._lock:
                        self._snapshot.retriever.cache.clear()

    def _observe_control(self, control: Control):
        with self._lock:
            previous = self._observed_control
            if previous is not None:
                if control.generation < previous.generation:
                    raise CorpusInvalid("Control generation regressed")
                if control.generation == previous.generation:
                    if control != previous:
                        self._conflicted_generation = control.generation
                    if self._conflicted_generation == control.generation:
                        raise CorpusInvalid("Control generation has conflicting observations")
            # Observation is independent of activation. Failed hydration must
            # never let a subsequently restored older pointer appear current.
            self._observed_control = control
            self._conflicted_generation = None

    def reconcile(self, store):
        """All blocking reads, validation and BM25 construction run in the worker."""
        with self._reconcile_lock:
            try:
                control = store.control()
                self._observe_control(control)
                with self._lock:
                    snapshot = self._snapshot
                # Validate immutable bytes on every authoritative check, including
                # same-revision checks. A corrupt/missing release cannot renew a lease.
                release = validate_release(
                    store.release(control.revision), self.config.source_namespace,
                    self.config.organization_namespace, now=self._wall_clock(),
                )
                if release.revision != control.revision:
                    raise CorpusInvalid("Control/release revision mismatch")
                if (
                    self.config.expected_corpus_revision
                    and release.corpus["corpus_revision"] != self.config.expected_corpus_revision
                ):
                    raise CorpusInvalid("Pinned corpus revision mismatch")
                if snapshot is None or snapshot.release.revision != release.revision:
                    snapshot = Snapshot(
                        release, MemoryRetriever(self.config, release, clock=self._clock),
                        self._wall_clock().isoformat(),
                    )
                # The second authoritative read occurs AFTER index construction.
                # A withdrawn/replaced release cannot win a slow-build swap.
                final_control = store.control()
                self._observe_control(final_control)
                if final_control != control:
                    raise CorpusInvalid("Active control changed before activation")
                if self._wall_clock() >= release.valid_until:
                    raise CorpusInvalid("Release expired during activation")
                with self._lock:
                    # Legacy automatic route ownership is the immutable bundled
                    # alias catalog. New release vocabulary is immediately usable
                    # on the dedicated endpoint, never a new automatic intercept.
                    self._snapshot, self._control = snapshot, control
                    self._last_success = self._clock()
                    self._last_success_at = self._wall_clock().isoformat()
                    self._last_error = None
                    self._allowed = True
                return "healthy"
            except (InvalidControlObservation, UnavailableControlObservation) as exc:
                invalid = isinstance(exc, InvalidControlObservation)
                for observed in exc.controls:
                    try:
                        self._observe_control(observed)
                    except CorpusInvalid:
                        invalid = True
                self._fail(
                    "invalid_authority" if invalid else "transport_unavailable",
                    disable=invalid,
                )
                return "invalid" if invalid else "unavailable"
            except StoreUnavailable:
                self._fail("transport_unavailable", disable=False)
                return "unavailable"
            except (ValueError, TypeError, KeyError, RecursionError, OSError):
                self._fail("invalid_authority", disable=True)
                return "invalid"

    def _run(self):
        store = None
        subscribed = False
        next_poll = next_subscribe = 0
        backoff = 1.0
        last_hint = float("-inf")
        try:
            while not self._stop.is_set():
                now = self._clock()
                if store is None:
                    try:
                        store = self._store_factory()
                    except Exception:
                        self._fail("transport_initialization_failed", disable=False)
                        self._stop.wait(backoff)
                        backoff = min(30, backoff * 2)
                        continue
                if now >= next_poll:
                    if self.reconcile(store) == "unavailable":
                        store.close()
                        store, subscribed = None, False
                        next_poll = next_subscribe = 0
                        self._stop.wait(backoff * self._jitter(.8, 1.2))
                        backoff = min(30, backoff * 2)
                        continue
                    next_poll = self._clock() + self.redis_config.poll_seconds * self._jitter(.8, 1.2)
                if self._stop.is_set():
                    break
                if not subscribed and now >= next_subscribe:
                    try:
                        store.subscribe()
                        subscribed = True
                        backoff = 1
                        # Startup/reconnect reconciles regardless of a missed hint.
                        self.reconcile(store)
                    except Exception:
                        store.close()
                        store, subscribed = None, False
                        next_poll = next_subscribe = 0
                        self._stop.wait(backoff * self._jitter(.8, 1.2))
                        backoff = min(30, backoff * 2)
                        continue
                if subscribed:
                    try:
                        hint = store.notice(timeout=.25)
                        now = self._clock()
                        if hint is not None and now - last_hint >= 1:
                            # Invalid, duplicate or out-of-order hints only ask
                            # for an authoritative read; never change snapshot/lease.
                            last_hint = now
                            next_poll = min(next_poll, now + 1)
                    except Exception:
                        # Recreate the official provider as well as the socket:
                        # a terminal token-renewal error must not leave an old
                        # provider permanently without its renewal schedule.
                        store.close()
                        store, subscribed = None, False
                        next_poll = next_subscribe = 0
                        self._stop.wait(backoff * self._jitter(.8, 1.2))
                        backoff = min(30, backoff * 2)
                        continue
                self._stop.wait(.05)
        except Exception:
            self._fail("worker_failed", disable=True)
        finally:
            if store is not None:
                try:
                    store.close()
                except Exception:
                    self._fail("transport_close_failed", disable=True)

    def _available(self):
        return (
            self._allowed and self._snapshot is not None and self._last_success is not None
            and 0 <= self._clock() - self._last_success < self.redis_config.max_stale_seconds
            and self._wall_clock() < self._snapshot.release.valid_until
        )

    def status(self):
        with self._lock:
            available = self._available()
            snapshot = self._snapshot
            return {
                "backend": "redis",
                "status": ("stale" if self._last_error else "healthy") if available else "unavailable",
                "generation": self._control.generation if self._control else None,
                "observed_generation": (
                    self._observed_control.generation if self._observed_control else None
                ),
                "observed_revision": (
                    self._observed_control.revision if self._observed_control else None
                ),
                "observed_control_status": (
                    self._observed_control.status if self._observed_control else None
                ),
                "conflicted_generation": self._conflicted_generation,
                "active_revision": snapshot.release.revision if snapshot else None,
                "source_checked_at": snapshot.release.source_checked_at if snapshot else None,
                "activated_at": snapshot.activated_at if snapshot else None,
                "last_success_at": self._last_success_at,
                "valid_until": snapshot.release.valid_until.isoformat() if snapshot else None,
                "last_error": self._last_error or (None if available else "lease_or_content_expired"),
            }

    def topic_for(self, question):
        if not isinstance(question, str) or len(question) > MAX_QUESTION_CHARS:
            return None
        normalized = normalize_question(question)
        with self._lock:
            return normalized if normalized in self._aliases else None

    def response(self, alias):
        return self._respond(alias, exact=True)

    def query_response(self, question):
        return self._respond(question, exact=False)

    def _respond(self, question, *, exact):
        # Holding this lock through formatting gives a linearizable query and
        # prevents evidence, approval metadata or revision mixing during a swap.
        with self._lock:
            if not self._available():
                return 503, {
                    "id": f"procedure_{uuid4().hex}",
                    "retrieval_source": "curated_procedures",
                    "output_text": (
                        f"{NOTICE}\n\nThe selected curated procedure authority is unavailable. "
                        "No other source was queried. No live decision is supported."
                    ),
                    "retrieval": {"status": "unavailable", "backend": "redis", "evidence": []},
                }
            snapshot = self._snapshot
            if exact:
                topic = snapshot.retriever.topic_for(question)
                response = (
                    snapshot.retriever.response(topic) if topic is not None
                    else snapshot.retriever._format_response((), "no_match")
                )
            else:
                response = snapshot.retriever.query_response(question)
            response[1]["retrieval"].update({
                "backend": "redis", "release_revision": snapshot.release.revision,
                "generation": self._control.generation,
                "source_checked_at": snapshot.release.source_checked_at,
                "reviewed_at": snapshot.release.reviewed_at,
                "valid_until": snapshot.release.valid_until.isoformat(),
            })
            return response
