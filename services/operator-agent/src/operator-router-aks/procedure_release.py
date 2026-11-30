"""Strict, deterministic approved corpus releases; no cloud dependencies."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone

from procedure_corpus import (
    CorpusInvalid, canonical, read_json_bytes, revision, validate_corpus,
    validate_curation,
)

MAX_RELEASE_BYTES = 1_048_576
MAX_CONTROL_BYTES = 1024
# Redis Lua cjson uses 14-digit numeric serialization. Keep controls integral
# and exact in both JSON implementations, with decades of update headroom.
MAX_GENERATION = 2**31 - 1
SHA256 = re.compile(r"[0-9a-f]{64}")


def timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)", value,
    ):
        raise CorpusInvalid("Expected UTC RFC3339 timestamp")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CorpusInvalid("Invalid UTC timestamp") from exc


def bounded_object(raw: bytes, limit: int) -> dict:
    if not isinstance(raw, bytes) or len(raw) > limit:
        raise CorpusInvalid("JSON exceeds byte limit")
    value = read_json_bytes(raw)
    pending = [(value, 0)]
    while pending:
        item, depth = pending.pop()
        if depth > 16:
            raise CorpusInvalid("JSON exceeds depth limit")
        if isinstance(item, dict):
            pending.extend((v, depth + 1) for v in item.values())
        elif isinstance(item, list):
            pending.extend((v, depth + 1) for v in item)
    return value


def _text(value: object) -> bool:
    return (
        isinstance(value, str) and 0 < len(value) <= 200
        and value.strip() == value
        and not any(ord(c) < 32 or 0xD800 <= ord(c) <= 0xDFFF for c in value)
    )


@dataclass(frozen=True)
class Release:
    revision: str
    corpus: dict
    curation: dict
    source_commit: str
    source_checked_at: str
    reviewed_at: str
    valid_until: datetime
    raw: bytes


def validate_release(
    raw: bytes, source: str, organization: str, *, now: datetime | None = None,
) -> Release:
    now = now or datetime.now(timezone.utc)
    try:
        value = bounded_object(raw, MAX_RELEASE_BYTES)
        if set(value) != {
            "format_version", "source_namespace", "organization_namespace",
            "source_commit", "source_checked_at", "approval", "effective_at",
            "valid_until", "corpus", "curation", "corpus_hash", "curation_hash",
            "release_revision",
        } or type(value["format_version"]) is not int or value["format_version"] != 1:
            raise CorpusInvalid("Unsupported release format")
        if (
            not _text(source) or not _text(organization)
            or value["source_namespace"] != source
            or value["organization_namespace"] != organization
        ):
            raise CorpusInvalid("Release namespace mismatch")
        if not isinstance(value["source_commit"], str) or not re.fullmatch(
            r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value["source_commit"],
        ):
            raise CorpusInvalid("Invalid source commit")
        approval = value["approval"]
        if not isinstance(approval, dict) or set(approval) != {
            "status", "owner", "review_reference", "reviewed_at",
        } or approval["status"] != "approved" or not all(
            _text(approval[k]) for k in ("owner", "review_reference")
        ):
            raise CorpusInvalid("Explicit owner approval is required")
        checked = timestamp(value["source_checked_at"])
        reviewed = timestamp(approval["reviewed_at"])
        effective = timestamp(value["effective_at"])
        deadline = timestamp(value["valid_until"])
        if not checked <= reviewed <= effective <= now < deadline:
            raise CorpusInvalid("Release is not yet effective, expired or has invalid review dates")
        if not isinstance(value["curation"], dict) or not isinstance(value["corpus"], dict):
            raise CorpusInvalid("Missing release assets")
        curation = validate_curation(value["curation"])
        if (
            curation["source_namespace"] != source
            or curation["organization_namespace"] != organization
        ):
            raise CorpusInvalid("Curation namespace mismatch")
        corpus = validate_corpus(value["corpus"], curation)
        if (
            value["corpus_hash"] != revision(corpus)
            or value["curation_hash"] != revision(curation)
            or value["release_revision"] != revision({
                k: v for k, v in value.items() if k != "release_revision"
            })
        ):
            raise CorpusInvalid("Release integrity mismatch")
        wire = canonical(value)
        if len(wire) > MAX_RELEASE_BYTES:
            raise CorpusInvalid("Canonical release exceeds byte limit")
        return Release(
            value["release_revision"], corpus, curation, value["source_commit"],
            value["source_checked_at"], approval["reviewed_at"], deadline, wire,
        )
    except (KeyError, TypeError, UnicodeError, RecursionError) as exc:
        raise CorpusInvalid("Invalid release") from exc


def build_release(
    corpus: dict, curation: dict, *, source_commit: str, source_checked_at: str,
    owner: str, review_reference: str, reviewed_at: str, effective_at: str,
    valid_until: str, now: datetime | None = None,
) -> Release:
    value = {
        "format_version": 1,
        "source_namespace": curation["source_namespace"],
        "organization_namespace": curation["organization_namespace"],
        "source_commit": source_commit, "source_checked_at": source_checked_at,
        "approval": {
            "status": "approved", "owner": owner, "review_reference": review_reference,
            "reviewed_at": reviewed_at,
        },
        "effective_at": effective_at, "valid_until": valid_until,
        "corpus": corpus, "curation": curation,
        "corpus_hash": revision(corpus), "curation_hash": revision(curation),
    }
    value["release_revision"] = revision(value)
    return validate_release(
        canonical(value), curation["source_namespace"], curation["organization_namespace"],
        now=now,
    )


@dataclass(frozen=True)
class Control:
    generation: int
    revision: str
    status: str


def validate_control(raw: bytes) -> Control:
    value = bounded_object(raw, MAX_CONTROL_BYTES)
    if (
        set(value) != {"format_version", "generation", "revision", "status"}
        or type(value["format_version"]) is not int or value["format_version"] != 1
        or type(value["generation"]) is not int
        or not 1 <= value["generation"] <= MAX_GENERATION
        or not isinstance(value["revision"], str)
        or not SHA256.fullmatch(value["revision"])
        or value["status"] not in ("active", "withdrawn")
    ):
        raise CorpusInvalid("Invalid active control")
    return Control(value["generation"], value["revision"], value["status"])


@dataclass(frozen=True)
class Keys:
    source: str
    organization: str

    def __post_init__(self):
        if not _text(self.source) or not _text(self.organization):
            raise CorpusInvalid("Invalid Redis scope")

    @property
    def prefix(self) -> str:
        return "mira:procedures:{" + revision([self.organization, self.source]) + "}:"

    @property
    def active(self) -> str:
        return self.prefix + "active"

    @property
    def revoked(self) -> str:
        return self.prefix + "revoked"

    @property
    def channel(self) -> str:
        return self.prefix + "events"

    def release(self, release_revision: str) -> str:
        if not isinstance(release_revision, str) or not SHA256.fullmatch(release_revision):
            raise CorpusInvalid("Invalid release key")
        return self.prefix + "release:" + release_revision
