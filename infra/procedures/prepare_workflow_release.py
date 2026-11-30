#!/usr/bin/env python3
"""Validate a reviewed repository release and stage its exact canonical envelope."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services/operator-agent/src/operator-router-aks"))

from procedure_corpus import read_asset
from procedure_release import validate_release


def release_path(root: Path, value: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Release must be a repository-relative procedure-releases JSON file")
    allowed = root.resolve() / "procedure-releases"
    if allowed.is_symlink():
        raise ValueError("Release directory must not be a symlink")
    candidate = root / relative
    resolved = candidate.resolve(strict=True)
    if not resolved.is_relative_to(allowed) or resolved.suffix != ".json":
        raise ValueError("Release must resolve inside procedure-releases/")
    return resolved


def stage(
    root: Path, value: str, revision: str, source: str, organization: str, output: Path
) -> dict:
    if not re.fullmatch(r"[a-f0-9]{64}", revision):
        raise ValueError("Expected release revision must be a lowercase SHA256")
    release = validate_release(
        read_asset(release_path(root, value)), source, organization
    )
    if release.revision != revision:
        raise ValueError("Reviewed revision does not match the release envelope")
    with output.open("xb") as stream:
        stream.write(release.raw)
    return {"validated": True, "release_revision": release.revision}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--organization", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        result = stage(
            ROOT, args.release, args.revision, args.source, args.organization, args.output
        )
    except (ValueError, OSError) as error:
        parser.exit(1, f"Release staging failed: {error}\n")
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
