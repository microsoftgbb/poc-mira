"""Deterministic, explicitly curated document export and integrity validation.

Hashes identify content, not organizational approval or publisher authenticity.
The deployment must protect the curation and corpus as reviewed, read-only assets.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path, PurePosixPath

FORMAT_VERSION = 1
MAX_CORPUS_BYTES = 1_048_576
MAX_DOCUMENTS = 16
MAX_DOCUMENT_CHARS = 100_000
AUTHORITY = "curated-planning-training-reference"
NOTICE = (
    "Curated pack-authored planning/training reference only; not approved field "
    "switching instructions or manufacturer manuals. This does not authorize "
    "switching, field execution, or a decision on any live record."
)


class CorpusInvalid(ValueError):
    """The selected static authority cannot be safely used."""


def canonical(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode()


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def revision(value: object) -> str:
    return digest(canonical(value))


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise CorpusInvalid("Duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(_: str):
    raise CorpusInvalid("Non-standard JSON number")


def read_json_bytes(raw: bytes) -> dict:
    if len(raw) > MAX_CORPUS_BYTES:
        raise CorpusInvalid("Asset exceeds size limit")
    try:
        value = json.loads(
            raw, object_pairs_hook=_unique_object, parse_constant=_reject_constant,
        )
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise CorpusInvalid("Invalid JSON asset") from exc
    if not isinstance(value, dict):
        raise CorpusInvalid("Expected a JSON object")
    return value


def read_asset(path: Path) -> bytes:
    with path.open("rb") as source:
        raw = source.read(MAX_CORPUS_BYTES + 1)
    if len(raw) > MAX_CORPUS_BYTES:
        raise CorpusInvalid("Asset exceeds size limit")
    return raw


def normalize_question(question: str) -> str:
    """Formatting equivalence only: never discard names, IDs or extra clauses."""
    return " ".join(re.sub(r"[?.,!]", " ", question.casefold()).split())


def valid_relative_id(value: object) -> bool:
    if not isinstance(value, str) or "\\" in value:
        return False
    path = PurePosixPath(value)
    return (
        not path.is_absolute()
        and ".." not in path.parts
        and str(path) == value
        and path.suffix == ".md"
    )


def validate_curation(value: dict) -> dict:
    required = {
        "format_version", "source_namespace", "organization_namespace",
        "organization_name", "authority", "documents", "topics",
    }
    if (
        set(value) != required or type(value["format_version"]) is not int
        or value["format_version"] != FORMAT_VERSION
    ):
        raise CorpusInvalid("Unsupported curation format")
    if value["authority"] != AUTHORITY:
        raise CorpusInvalid("Unsupported source authority")
    for key in ("source_namespace", "organization_namespace", "organization_name"):
        text = value[key]
        if (
            not isinstance(text, str) or not text.strip() or len(text) > 200
            or any(ord(c) < 32 for c in text)
        ):
            raise CorpusInvalid("Invalid source namespace or organization")
    documents = value["documents"]
    if (
        not isinstance(documents, list) or not 1 <= len(documents) <= MAX_DOCUMENTS
        or not all(valid_relative_id(item) for item in documents)
        or documents != sorted(set(documents))
    ):
        raise CorpusInvalid("Invalid explicit document scope")
    topics = value["topics"]
    if not isinstance(topics, list) or not 1 <= len(topics) <= 64:
        raise CorpusInvalid("Invalid topic scope")
    topic_ids, questions = set(), set()
    for topic in topics:
        if not isinstance(topic, dict) or set(topic) != {
            "id", "questions", "search", "sections",
        }:
            raise CorpusInvalid("Invalid retrieval topic")
        topic_id = topic["id"]
        if (
            not isinstance(topic_id, str)
            or not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", topic_id)
            or topic_id in topic_ids
        ):
            raise CorpusInvalid("Invalid or duplicate topic ID")
        topic_ids.add(topic_id)
        if not isinstance(topic["search"], str) or not 1 <= len(topic["search"]) <= 500:
            raise CorpusInvalid("Invalid retrieval terms")
        aliases = topic["questions"]
        if not isinstance(aliases, list) or not 1 <= len(aliases) <= 32:
            raise CorpusInvalid("Invalid reviewed questions")
        for question in aliases:
            if not isinstance(question, str) or not 1 <= len(question) <= 500:
                raise CorpusInvalid("Invalid reviewed question")
            normalized = normalize_question(question)
            if normalized in questions:
                raise CorpusInvalid("Duplicate reviewed question")
            questions.add(normalized)
        scopes = topic["sections"]
        if not isinstance(scopes, dict) or not scopes:
            raise CorpusInvalid("Missing section search scope")
        section_count = 0
        for document, headings in scopes.items():
            if document not in documents or not isinstance(headings, list) or not headings:
                raise CorpusInvalid("Section outside curated source scope")
            if not all(isinstance(h, str) and 0 < len(h) < 200 for h in headings):
                raise CorpusInvalid("Invalid section headings")
            if len(headings) != len(set(headings)):
                raise CorpusInvalid("Duplicate section reference")
            section_count += len(headings)
        if section_count > 3:
            raise CorpusInvalid("Topic exceeds the whole-section retrieval limit")
    return value


def sections(content: str) -> list[tuple[str, str]]:
    """Return whole level-two sections; retain tables and qualifications intact."""
    result = []
    for match in re.finditer(r"^## (.+)\n([\s\S]*?)(?=^## |\Z)", content, re.MULTILINE):
        heading, body = match.group(1).strip(), match.group(2).strip()
        if body:
            result.append((heading, body))
    return result


def build_corpus(curation: dict, source_root: Path) -> dict:
    validate_curation(curation)
    root = source_root.resolve(strict=True)
    documents = []
    for document_id in curation["documents"]:
        path = root / document_id
        if path.resolve(strict=True) != path:
            raise CorpusInvalid("Symlinked sources are not accepted")
        raw = read_asset(path)
        text = raw.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
        text = re.sub(
            r"\{\{\s*organization_name\s*\}\}",
            lambda _: curation["organization_name"],
            text,
        )
        if "{{" in text or "}}" in text or not text.startswith("# "):
            raise CorpusInvalid("Unrendered template or missing document title")
        if len(text) > MAX_DOCUMENT_CHARS:
            raise CorpusInvalid("Document exceeds size limit")
        documents.append({
            "id": document_id,
            "title": text.splitlines()[0][2:].strip(),
            "source_revision": digest(raw),
            "content_revision": digest(text.encode()),
            "content": text,
        })
    payload = {
        "format_version": FORMAT_VERSION,
        "source_namespace": curation["source_namespace"],
        "organization_namespace": curation["organization_namespace"],
        "organization_name": curation["organization_name"],
        "authority": AUTHORITY,
        "notice": NOTICE,
        "curation_revision": revision(curation),
        "documents": documents,
    }
    payload["corpus_revision"] = revision(payload)
    validate_corpus(payload, curation)
    return payload


def validate_corpus(value: dict, curation: dict, expected_revision: str = "") -> dict:
    keys = {
        "format_version", "source_namespace", "organization_namespace",
        "organization_name", "authority", "notice", "curation_revision",
        "documents", "corpus_revision",
    }
    if (
        set(value) != keys or type(value["format_version"]) is not int
        or value["format_version"] != FORMAT_VERSION
    ):
        raise CorpusInvalid("Unsupported corpus format")
    for key in ("source_namespace", "organization_namespace", "organization_name", "authority"):
        if value[key] != curation[key]:
            raise CorpusInvalid("Corpus source/organization mismatch")
    if value["notice"] != NOTICE or value["curation_revision"] != revision(curation):
        raise CorpusInvalid("Stale or mismatched curation revision")
    actual = revision({k: v for k, v in value.items() if k != "corpus_revision"})
    if value["corpus_revision"] != actual or (expected_revision and actual != expected_revision):
        raise CorpusInvalid("Corrupt or unexpected corpus revision")
    documents = value["documents"]
    if not isinstance(documents, list) or len(documents) != len(curation["documents"]):
        raise CorpusInvalid("Unexpected documents")
    for document, expected_id in zip(documents, curation["documents"]):
        if not isinstance(document, dict) or set(document) != {
            "id", "title", "source_revision", "content_revision", "content",
        }:
            raise CorpusInvalid("Invalid document shape")
        if document["id"] != expected_id:
            raise CorpusInvalid("Unexpected document identity or ordering")
        content = document["content"]
        if (
            not isinstance(content, str) or not 1 <= len(content) <= MAX_DOCUMENT_CHARS
            or not content.startswith("# ") or "{{" in content or "}}" in content
        ):
            raise CorpusInvalid("Invalid document content")
        if document["title"] != content.splitlines()[0][2:].strip():
            raise CorpusInvalid("Document title mismatch")
        if document["content_revision"] != digest(content.encode()):
            raise CorpusInvalid("Document content revision mismatch")
        if not isinstance(document["source_revision"], str) or not re.fullmatch(
            r"[0-9a-f]{64}", document["source_revision"],
        ):
            raise CorpusInvalid("Invalid source revision")
        headings = [heading for heading, _ in sections(content)]
        if len(headings) != len(set(headings)):
            raise CorpusInvalid("Duplicate section heading")
        for topic in curation["topics"]:
            if any(h not in headings for h in topic["sections"].get(expected_id, [])):
                raise CorpusInvalid("Stale curated section reference")
    return value
