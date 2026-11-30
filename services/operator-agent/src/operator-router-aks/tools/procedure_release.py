#!/usr/bin/env python3
"""Build/validate reviewed releases offline; explicitly publish, withdraw or rollback."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from procedure_corpus import CorpusInvalid, read_asset, read_json_bytes
from procedure_publisher import Publisher
from procedure_release import Keys, build_release, timestamp, validate_release


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--source", required=True)
    result.add_argument("--organization", required=True)
    commands = result.add_subparsers(dest="action", required=True)
    build = commands.add_parser("build", help="Export existing reviewed assets as one envelope")
    for field in (
        "corpus", "curation", "output", "source-commit", "source-checked-at",
        "owner", "review-reference", "reviewed-at", "effective-at", "valid-until",
    ):
        build.add_argument("--" + field, required=True)
    validate = commands.add_parser("validate")
    validate.add_argument("--release", required=True)
    for action in ("publish", "rollback", "withdraw", "revoke"):
        command = commands.add_parser(action)
        command.add_argument("--expected-generation", required=True, type=int)
        command.add_argument("--dry-run", action="store_true")
        command.add_argument(
            "--github-oidc", action="store_true",
            help="Use explicit in-memory GitHub Actions OIDC federation (publisher only)",
        )
        if action in ("publish", "rollback"):
            command.add_argument("--release", required=True)
        else:
            command.add_argument("--revision", required=True)
            command.add_argument("--owner", required=True)
            command.add_argument("--review-reference", required=True)
            command.add_argument("--reviewed-at", required=True)
    return result


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        keys = Keys(args.source, args.organization)
        if args.action == "build":
            release = build_release(
                read_json_bytes(read_asset(Path(args.corpus))),
                read_json_bytes(read_asset(Path(args.curation))),
                **{key: getattr(args, key) for key in (
                    "source_commit", "source_checked_at", "owner", "review_reference",
                    "reviewed_at", "effective_at", "valid_until",
                )},
            )
            # Independently selected CLI namespaces must match the envelope.
            validate_release(release.raw, args.source, args.organization)
            Path(args.output).write_bytes(release.raw)
        elif args.action in ("validate", "publish", "rollback"):
            release = validate_release(
                read_asset(Path(args.release)), args.source, args.organization,
            )
        else:
            keys.release(args.revision)
            if timestamp(args.reviewed_at) > datetime.now(timezone.utc):
                raise CorpusInvalid("Review timestamp is in the future")
            for value in (args.owner, args.review_reference):
                if not value.strip() or len(value) > 200 or any(ord(c) < 32 for c in value):
                    raise CorpusInvalid("Explicit review ownership/reference is required")
            release = None
        receipt = {
            "action": args.action, "scope": keys.prefix,
            "revision": release.revision if release else args.revision,
            "validated": True, "committed": False,
        }
        if args.action in ("publish", "rollback", "withdraw", "revoke"):
            from procedure_release import MAX_GENERATION
            if not 0 <= args.expected_generation < MAX_GENERATION:
                raise CorpusInvalid("Invalid expected generation")
            receipt["expected_generation"] = args.expected_generation
            receipt["dry_run"] = args.dry_run
            if release is None:
                receipt["review"] = {
                    "owner": args.owner, "review_reference": args.review_reference,
                    "reviewed_at": args.reviewed_at,
                }
            if not args.dry_run:
                from procedure_redis import RedisConfig, close_client, create_client
                client, provider = create_client(
                    RedisConfig.from_environment(), github_oidc=args.github_oidc,
                )
                try:
                    receipt.update(Publisher(client, keys).commit(
                        args.action, expected_generation=args.expected_generation,
                        raw=release.raw if release else None,
                        revision=release.revision if release else args.revision,
                    ))
                finally:
                    close_client(client, provider)
        print(json.dumps(receipt, sort_keys=True))
        return 0
    except Exception:
        # SDK construction/auth/close failures can contain endpoint or identity
        # context. Return a redacted nonzero receipt, never their traceback.
        print(json.dumps({
            "action": args.action, "error": "validation_or_publish_failed",
            "instruction": "No retry with a guessed generation; verify scoped control and inputs.",
        }), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
