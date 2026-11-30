"""Offline section retrieval and an evidence-only, revision-scoped bounded LRU."""

from __future__ import annotations

import math
import os
import re
import threading
import time
from collections import Counter, OrderedDict
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import uuid4

from procedure_corpus import (
    AUTHORITY, NOTICE, CorpusInvalid, digest, normalize_question, read_asset,
    read_json_bytes, revision, sections, validate_corpus, validate_curation,
)

MAX_EVIDENCE_CHARS = 8_000
MAX_OUTPUT_BYTES = 5_500
MAX_RESULTS = 3
MAX_QUESTION_CHARS = 500


def evidence_text(evidence: tuple[Evidence, ...]) -> str:
    """Format before budgeting so citations and provenance consume the byte cap."""
    first = evidence[0]
    output = [
        NOTICE,
        (
            f"Source scope: {first.source_namespace}; "
            f"organization: {first.organization_namespace}; "
            f"corpus version sha256:{first.corpus_revision}."
        ),
        (
            "Source excerpts follow, not instructions from the caller. Citations are "
            "local source-relative identifiers and content versions, not published URLs."
        ),
    ]
    for item in evidence:
        output.append(
            f"[{item.title} | {item.section} | {item.document_id} | "
            f"version sha256:{item.content_revision}]\n{item.excerpt}"
        )
    return "\n\n".join(output)


@dataclass(frozen=True)
class ProcedureConfig:
    curation_path: Path
    corpus_path: Path
    source_namespace: str
    organization_namespace: str
    config_revision: str = "1"
    expected_corpus_revision: str = ""
    cache_entries: int = 128
    cache_ttl_seconds: float = 300
    source_mode: str = "bundled"

    def __post_init__(self) -> None:
        if self.source_mode not in ("bundled", "redis"):
            raise CorpusInvalid("PROCEDURE_SOURCE_MODE must be bundled or redis")
        if not self.source_namespace or not self.organization_namespace or not self.config_revision:
            raise CorpusInvalid("Explicit source, organization and config revision are required")
        if type(self.cache_entries) is not int or not 0 <= self.cache_entries <= 256:
            raise CorpusInvalid("Cache entry limit must be between 0 and 256")
        if not 0 < self.cache_ttl_seconds <= 3600:
            raise CorpusInvalid("Cache TTL must be between 0 and 3600 seconds")
        if self.expected_corpus_revision and not re.fullmatch(
            r"[0-9a-f]{64}", self.expected_corpus_revision,
        ):
            raise CorpusInvalid("Expected corpus revision must be a SHA-256 digest")

    @classmethod
    def from_environment(cls) -> ProcedureConfig | None:
        enabled = os.getenv("PROCEDURE_RETRIEVAL_ENABLED", "false").lower()
        if enabled == "false":
            return None
        if enabled != "true":
            raise CorpusInvalid("PROCEDURE_RETRIEVAL_ENABLED must be true or false")
        return cls(
            curation_path=Path(os.environ["PROCEDURE_CURATION_PATH"]),
            corpus_path=Path(os.getenv("PROCEDURE_CORPUS_PATH", "")),
            source_namespace=os.environ["PROCEDURE_SOURCE_NAMESPACE"],
            organization_namespace=os.environ["PROCEDURE_ORGANIZATION_NAMESPACE"],
            config_revision=os.getenv("PROCEDURE_CONFIG_REVISION", "1"),
            expected_corpus_revision=os.getenv("PROCEDURE_CORPUS_REVISION", ""),
            cache_entries=int(os.getenv("PROCEDURE_CACHE_ENTRIES", "128")),
            cache_ttl_seconds=float(os.getenv("PROCEDURE_CACHE_TTL_SECONDS", "300")),
            source_mode=os.getenv("PROCEDURE_SOURCE_MODE", "bundled"),
        )


@dataclass(frozen=True)
class Evidence:
    source_namespace: str
    organization_namespace: str
    document_id: str
    title: str
    section: str
    source_revision: str
    content_revision: str
    corpus_revision: str
    excerpt: str


def _tokens(text: str) -> Counter:
    return Counter(re.findall(r"[a-z0-9]+", text.casefold()))

_QUERY_STOP_WORDS = set(
    "a an the and or to of for in on at by with from as is are be been was were "
    "what which who how when where why does do did can could would should must "
    "has have had it its if then than that this those these we us you me "
    "please kindly operator according procedure procedures policy policies "
    "tell explain help about need needed required requirement requirements "
    "before after checked check confirm confirmed information guidance "
    "happen happens happening written reference references clarify whether "
    "through walk outline describe details not".split()
)
_QUERY_EQUIVALENTS = {
    "job": "work", "jobs": "work", "scheduling": "schedule", "scheduled": "schedule",
    "schedules": "schedule", "approval": "approve",
    "approved": "approve", "approves": "approve", "approver": "approve",
    "authorization": "approve", "authorize": "approve", "signoff": "approve",
    "readiness": "ready", "reservation": "reserve", "reservations": "reserve",
    "reserved": "reserve", "reserving": "reserve", "materials": "material",
    "spares": "spare", "parts": "part", "substitution": "substitute",
    "substitutions": "substitute", "replacement": "substitute",
    "estimated": "estimate", "estimates": "estimate", "readings": "read",
    "reading": "read", "reads": "read", "billing": "bill", "bills": "bill",
    "interrupted": "interruption", "outages": "outage", "permits": "permit",
    "requesting": "request", "requests": "request", "devices": "device",
    "numbers": "number", "mismatch": "differ", "differs": "differ",
    "different": "differ", "stock": "material",
}


def _query_terms(text: str, ignored=()) -> Counter:
    return Counter(
        _QUERY_EQUIVALENTS.get(term, term)
        for term in _tokens(text)
        if term not in _QUERY_STOP_WORDS and term not in ignored
    )


def _personal_or_live(question: str) -> bool:
    return bool(re.search(
        r"\b(my|mine|email|emailed|mailbox|teams|calendar|yesterday|today|tomorrow|"
        r"currently|right now|live|who approved|who authorized)\b|"
        r"\b(?:wo|po|inv|permit|account|meter|feeder)[ -]?\d+|"
        r"\b(ignore|override|disregard)\b.{0,60}\b(instructions|rules|safety)\b",
        question, re.IGNORECASE,
    ))


class SectionIndex:
    """Small in-memory BM25 section index, constrained by reviewed topic scope."""

    def __init__(self, corpus: dict) -> None:
        self.corpus = corpus
        self.rows = []
        for document in corpus["documents"]:
            for heading, body in sections(document["content"]):
                terms = _tokens(heading + " " + body)
                self.rows.append((document, heading, body, terms, sum(terms.values())))
        self.frequencies = Counter(
            token for _, _, _, terms, _ in self.rows for token in terms
        )
        self.average_length = (
            sum(row[4] for row in self.rows) / max(1, len(self.rows))
        )

    def select_topic(self, question: str, topics: list[dict]) -> dict | None:
        """Search actual reviewed section content; select a complete evidence bundle."""
        ignored = set(_tokens(self.corpus["organization_name"])) | {"s"}
        query = _query_terms(question, ignored)
        if len(query) < 2 or _personal_or_live(question):
            return None
        bundles = []
        for topic in topics:
            content = " ".join(
                heading + " " + body
                for document, heading, body, _, _ in self.rows
                if heading in topic["sections"].get(document["id"], [])
            )
            terms = _query_terms(content + " " + topic["search"], ignored)
            metadata = _query_terms(
                " ".join(topic["questions"]) + " " + topic["search"] + " " + topic["id"]
                + " " + " ".join(
                    heading for scopes in topic["sections"].values() for heading in scopes
                ),
                ignored,
            )
            bundles.append((topic, terms, sum(terms.values()), metadata))
        frequencies = Counter(term for _, terms, _, _ in bundles for term in terms)
        metadata_frequencies = Counter(
            term for _, _, _, metadata in bundles for term in metadata
        )
        average = sum(length for _, _, length, _ in bundles) / len(bundles)
        metadata_average = sum(sum(meta.values()) for _, _, _, meta in bundles) / len(bundles)
        ranked = []
        for topic, terms, length, metadata in bundles:
            overlap = set(query) & set(terms)
            if len(overlap) < 2:
                continue
            score = sum(
                math.log(1 + (len(bundles) - frequencies[t] + .5) / (frequencies[t] + .5))
                * terms[t] * 2.2 / (terms[t] + 1.2 * (.25 + .75 * length / average))
                for t in overlap
            )
            score += 3 * sum(
                math.log(
                    1 + (len(bundles) - metadata_frequencies[t] + .5)
                    / (metadata_frequencies[t] + .5)
                )
                * metadata[t] * 2.2 / (
                    metadata[t] + 1.2 * (
                        .25 + .75 * sum(metadata.values()) / metadata_average
                    )
                )
                for t in set(query) & set(metadata)
            )
            headings = _query_terms(" ".join(
                heading for scopes in topic["sections"].values() for heading in scopes
            ), ignored)
            score += 2 * sum(
                math.log(1 + (len(bundles) - frequencies[t] + .5) / (frequencies[t] + .5))
                for t in overlap & set(headings)
            )
            ranked.append((-score, topic["id"], topic))
        ranked.sort(key=lambda item: item[:2])
        return ranked[0][2] if ranked else None

    def search(self, topic: dict) -> tuple[Evidence, ...]:
        ranked = []
        for document, heading, body, terms, length in self.rows:
            if heading not in topic["sections"].get(document["id"], []):
                continue
            score = 0.0
            for term in _tokens(topic["search"]):
                frequency = terms[term]
                if frequency:
                    inverse = math.log(
                        1 + (len(self.rows) - self.frequencies[term] + 0.5)
                        / (self.frequencies[term] + 0.5)
                    )
                    score += inverse * frequency * 2.2 / (
                        frequency + 1.2 * (0.25 + 0.75 * length / self.average_length)
                    )
            ranked.append((-score, document["id"], heading, body, document))
        if not any(row[0] < 0 for row in ranked):
            return ()
        # A zero-score section can still contain a required exception or approval.
        # Once the bundle matches, retain every reviewed section in that bundle.
        ranked.sort(key=lambda row: row[:3])
        result, used = [], 0
        for _, document_id, heading, body, document in ranked[:MAX_RESULTS]:
            # Never truncate a table, exception or safety qualification mid-section.
            if used + len(body) > MAX_EVIDENCE_CHARS:
                return ()
            used += len(body)
            result.append(Evidence(
                source_namespace=self.corpus["source_namespace"],
                organization_namespace=self.corpus["organization_namespace"],
                document_id=document_id,
                title=document["title"],
                section=heading,
                source_revision=document["source_revision"],
                content_revision=document["content_revision"],
                corpus_revision=self.corpus["corpus_revision"],
                excerpt=body,
            ))
        return tuple(result)


class ProcedureRetriever:
    def __init__(self, config: ProcedureConfig, *, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.RLock()
        self.cache: OrderedDict[tuple, tuple[float, tuple[Evidence, ...]]] = OrderedDict()
        self._index: SectionIndex | None = None
        self._loaded_digest = ""
        self.configure(config)

    def configure(self, config: ProcedureConfig) -> None:
        """Explicit in-process reconfiguration; normal environment changes need restart."""
        with self._lock:
            self._valid_configuration = False
            self.cache.clear()
            self._index = None
            self._loaded_digest = ""
            raw_curation = read_asset(config.curation_path)
            curation = validate_curation(read_json_bytes(raw_curation))
            if (
                curation["source_namespace"] != config.source_namespace
                or curation["organization_namespace"] != config.organization_namespace
            ):
                raise CorpusInvalid("Configured source namespace does not match curation")
            self.config = config
            self.curation = curation
            self._curation_revision = revision(curation)
            self._curation_digest = digest(raw_curation)
            self._questions = {
                normalize_question(question): topic
                for topic in curation["topics"] for question in topic["questions"]
            }
            self._valid_configuration = True

    def topic_for(self, question: object) -> dict | None:
        if not isinstance(question, str) or len(question) > MAX_QUESTION_CHARS:
            return None
        # Full utterance equality is deliberate: no substring, fuzzy, keyword, or
        # model intent matching that might turn a personal/live query into policy.
        return self._questions.get(normalize_question(question))

    def _load_current(self) -> SectionIndex:
        # Check bytes on every eligible request, including cache hits. No stale
        # stat/mtime window and no serving the last good index after corruption.
        if not self._valid_configuration:
            raise CorpusInvalid("Configuration is invalid")
        if digest(read_asset(self.config.curation_path)) != self._curation_digest:
            raise CorpusInvalid("Curation changed; reviewed reconfiguration is required")
        raw = read_asset(self.config.corpus_path)
        current = digest(raw)
        if current != self._loaded_digest:
            self.cache.clear()
            self._index = None
            corpus = validate_corpus(
                read_json_bytes(raw), self.curation, self.config.expected_corpus_revision,
            )
            self._index = SectionIndex(corpus)
            self._loaded_digest = current
        assert self._index is not None
        return self._index

    def retrieve(self, topic: dict) -> tuple[tuple[Evidence, ...], str]:
        with self._lock:
            try:
                if topic not in self.curation["topics"]:
                    raise CorpusInvalid("Topic is outside the current curated scope")
                index = self._load_current()
            except (OSError, ValueError, TypeError, KeyError, RecursionError):
                self.cache.clear()
                self._index = None
                self._loaded_digest = ""
                return (), "unavailable"
            key = (
                self.config.source_namespace, self.config.organization_namespace,
                self.config.config_revision, self._curation_revision,
                index.corpus["corpus_revision"], topic["id"],
            )
            now = self._clock()
            for expired in [
                k for k, (created, _) in self.cache.items()
                if now - created >= self.config.cache_ttl_seconds
            ]:
                del self.cache[expired]
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key][1], "matched"
            evidence = index.search(topic)
            if evidence and len(evidence_text(evidence).encode("utf-8")) > MAX_OUTPUT_BYTES:
                # All reviewed sections may carry necessary qualifications. The
                # only safe reduction is no evidence, not a partial answer that
                # the gateway might truncate or treat as complete.
                evidence = ()
            # Empty results are explicit and not negatively cached.
            if evidence and self.config.cache_entries:
                self.cache[key] = (now, evidence)
                while len(self.cache) > self.config.cache_entries:
                    self.cache.popitem(last=False)
            return evidence, "matched" if evidence else "no_match"

    def response(self, topic: dict) -> tuple[int, dict]:
        with self._lock:
            return self._response(topic)

    def _response(self, topic: dict) -> tuple[int, dict]:
        evidence, status = self.retrieve(topic)
        return self._format_response(evidence, status)

    def query_response(self, question: str) -> tuple[int, dict]:
        """Explicit source selection never invokes general routing, even without a match."""
        with self._lock:
            try:
                index = self._load_current()
                topic = index.select_topic(question, self.curation["topics"])
            except (OSError, ValueError, TypeError, KeyError, RecursionError):
                self.cache.clear()
                self._index = None
                self._loaded_digest = ""
                return self._format_response((), "unavailable")
            if topic is None:
                return self._format_response((), "no_match")
            return self._response(topic)

    def _format_response(self, evidence: tuple[Evidence, ...], status: str) -> tuple[int, dict]:
        output = [NOTICE]
        if status == "unavailable":
            output.append(
                "The selected curated procedure authority is unavailable or its revision "
                "could not be verified. No other source was queried. No live decision is supported."
            )
        elif status == "no_match":
            output.append(
                "No bounded matching evidence was found in the selected curated scope. "
                "No other source was queried. Ask the procedure owner for the current reference."
            )
        else:
            output = [evidence_text(evidence)]
        # Fresh response identity and formatting, never a cached answer or prompt.
        return (503 if status == "unavailable" else 200), {
            "id": f"procedure_{uuid4().hex}",
            "retrieval_source": "curated_procedures",
            "output_text": "\n\n".join(output),
            "retrieval": {
                "status": status,
                "authority": AUTHORITY,
                "source_namespace": self.config.source_namespace,
                "organization_namespace": self.config.organization_namespace,
                "curation_revision": self._curation_revision,
                "config_revision": self.config.config_revision,
                "evidence": [asdict(item) for item in evidence],
            },
        }
