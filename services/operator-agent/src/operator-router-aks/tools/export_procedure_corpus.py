"""Export only explicitly curated Markdown; no runtime access to the source repo."""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from procedure_corpus import build_corpus, canonical, read_asset, read_json_bytes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--curation", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    corpus = build_corpus(read_json_bytes(read_asset(args.curation)), args.source_root)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(canonical(corpus))
    print(f"documents={len(corpus['documents'])} corpus_revision={corpus['corpus_revision']}")


if __name__ == "__main__":
    main()
