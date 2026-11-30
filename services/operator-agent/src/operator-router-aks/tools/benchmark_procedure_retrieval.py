"""Measure local validation/search/cache/ASGI latency, not network or voice latency."""

import argparse
import asyncio
import json
import platform
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from procedure_corpus import read_asset, read_json_bytes
from procedure_http import ProcedureMiddleware
from procedure_retrieval import MAX_OUTPUT_BYTES, ProcedureConfig, ProcedureRetriever


def metrics(samples):
    ordered = sorted(samples)
    return {
        "samples": len(samples),
        "median_ms": round(statistics.median(samples), 3),
        "p95_ms": round(ordered[max(0, int(len(ordered) * .95 + .999) - 1)], 3),
        "max_ms": round(max(samples), 3),
    }


async def invoke(app, question, explicit_source=False):
    payload = {"input": question}
    if explicit_source:
        payload["retrieval_source"] = "curated_procedures"
    raw = json.dumps(payload).encode()
    events = []

    async def receive():
        return {"type": "http.request", "body": raw, "more_body": False}

    async def send(event):
        events.append(event)

    await app(
        {"type": "http", "method": "POST",
         "path": "/procedures/responses" if explicit_source else "/responses",
         "headers": [(b"content-type", b"application/json")]},
        receive, send,
    )
    assert events[0]["status"] == 200
    response = json.loads(events[1]["body"])
    assert response["retrieval"]["status"] == "matched"
    assert response["retrieval_source"] == "curated_procedures"
    output_bytes = len(response["output_text"].encode("utf-8"))
    assert output_bytes <= MAX_OUTPUT_BYTES
    return output_bytes


async def benchmark(args):
    curation = read_json_bytes(read_asset(args.curation))
    config = ProcedureConfig(
        args.curation, args.corpus, curation["source_namespace"],
        curation["organization_namespace"],
    )

    async def general(*_):
        raise AssertionError("General router/model/Work IQ must not be called")

    results, cold_all, warm_all = {}, [], []
    for topic in curation["topics"]:
        question = topic["questions"][0]
        if args.explicit_source:
            question = (
                f"Operator, according to {curation['organization_name']}, "
                + question[0].lower() + question[1:]
            )
        cold, warm = [], []
        for _ in range(args.cold_runs):
            start = time.perf_counter()
            app = ProcedureMiddleware(general, retriever=ProcedureRetriever(config))
            output_bytes = await invoke(app, question, args.explicit_source)
            cold.append((time.perf_counter() - start) * 1000)
        retriever = ProcedureRetriever(config)
        app = ProcedureMiddleware(general, retriever=retriever)
        await invoke(app, question, args.explicit_source)
        for _ in range(args.warm_runs):
            start = time.perf_counter()
            await invoke(app, question, args.explicit_source)
            warm.append((time.perf_counter() - start) * 1000)
        results[topic["id"]] = {
            "output_text_bytes": output_bytes,
            "cold": metrics(cold),
            "warm": metrics(warm),
        }
        cold_all.extend(cold)
        warm_all.extend(warm)
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system() + " " + platform.machine(),
        "cold_definition": "new retriever, curation + corpus validation/index + first ASGI response",
        "warm_definition": "warm evidence cache, asset integrity reads + ASGI response",
        "not_measured": "process startup, cold OS disk cache, HTTP network, AKS, Realtime/audio",
        "corpus_revision": read_json_bytes(read_asset(args.corpus))["corpus_revision"],
        "general_calls": 0,
        "explicit_source": args.explicit_source,
        "cold": metrics(cold_all),
        "warm": metrics(warm_all),
        "topics": results,
    }, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curation", type=Path, required=True)
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--cold-runs", type=int, default=20)
    parser.add_argument("--warm-runs", type=int, default=100)
    parser.add_argument("--explicit-source", action="store_true")
    args = parser.parse_args()
    if args.cold_runs < 1 or args.warm_runs < 1:
        parser.error("Run counts must be positive")
    asyncio.run(benchmark(args))


if __name__ == "__main__":
    main()
