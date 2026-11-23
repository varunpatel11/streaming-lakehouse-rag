"""CLI entrypoint for running pipelines, DQ gates, RAG queries, and benchmarks."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from streaming_lakehouse_rag.config import get_settings
from streaming_lakehouse_rag.evals import run_rag_and_cdc_benchmark
from streaming_lakehouse_rag.lakehouse.iceberg_pipeline import IcebergLakehouse
from streaming_lakehouse_rag.rag.embeddings import build_embedder
from streaming_lakehouse_rag.rag.vector_store import IncrementalVectorIndex
from streaming_lakehouse_rag.stream.producer import generate_market_events, write_events_ndjson


def _init_stack():
    s = get_settings()
    lakehouse = IcebergLakehouse(
        warehouse_dir=s.resolve_path(s.warehouse_dir),
        duckdb_path=s.resolve_path(s.duckdb_path),
        dbt_project_dir=s.resolve_path(s.dbt_project_dir),
    )
    embedder = build_embedder(dim=s.embedding_dim, openai_api_key=s.openai_api_key)
    vector_index = IncrementalVectorIndex(
        db_dir=s.resolve_path(s.lancedb_dir),
        embedder=embedder,
    )
    return s, lakehouse, vector_index


def cmd_run_pipeline(events_count: int, duplicate_rate: float) -> dict:
    s, lakehouse, vector_index = _init_stack()
    t0 = time.perf_counter()
    events = generate_market_events(events_count, duplicate_rate=duplicate_rate)
    stream_file = s.resolve_path(s.data_dir) / "stream_events.ndjson"
    write_events_ndjson(events, stream_file)

    prev_snap = vector_index.load_last_snapshot_id()
    ingest_res = lakehouse.ingest_batch(events)
    dq = lakehouse.run_dq_checks()
    dbt_res = lakehouse.sync_to_duckdb_and_run_dbt()
    changed = lakehouse.read_silver_events(since_snapshot_id=prev_snap)
    vec_res = vector_index.upsert_incremental(
        changed, snapshot_id=ingest_res["silver_snapshot_id"]
    )
    elapsed = time.perf_counter() - t0
    return {
        "elapsed_sec": round(elapsed, 2),
        "events_per_sec": round(len(events) / max(elapsed, 0.001), 1),
        "ingest": ingest_res,
        "dq": dq.model_dump(),
        "dbt": dbt_res,
        "vector_sync": vec_res,
    }


def cmd_benchmark(events_count: int, updates: int, report_out: Path | None) -> dict:
    s, lakehouse, vector_index = _init_stack()
    t0 = time.perf_counter()
    events = generate_market_events(events_count, duplicate_rate=0.15)
    ingest_res = lakehouse.ingest_batch(events)
    ingest_sec = time.perf_counter() - t0

    dq = lakehouse.run_dq_checks()
    dbt_res = lakehouse.sync_to_duckdb_and_run_dbt()
    eval_report = run_rag_and_cdc_benchmark(
        lakehouse,
        vector_index,
        update_batch_size=updates,
    )

    payload = {
        "lakehouse_ingest": {
            "raw_events": len(events),
            "unique_silver_events": dq.total_silver_rows,
            "duplicates_removed": dq.duplicates_removed,
            "ingest_sec": round(ingest_sec, 3),
            "throughput_events_per_sec": round(len(events) / max(ingest_sec, 0.001), 1),
            "silver_snapshot_id": ingest_res["silver_snapshot_id"],
        },
        "dq": dq.model_dump(),
        "dbt": dbt_res,
        "rag_and_cdc_eval": eval_report.model_dump(),
    }
    if report_out:
        report_out.parent.mkdir(parents=True, exist_ok=True)
        report_out.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(prog="slr", description="Streaming Lakehouse + RAG CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run-pipeline", help="Generate events and run Bronze->Silver->Gold->RAG")
    p_run.add_argument("--events", type=int, default=500)
    p_run.add_argument("--duplicate-rate", type=float, default=0.15)

    p_bench = sub.add_parser("benchmark", help="Run full pipeline + RAG + CDC speedup benchmark")
    p_bench.add_argument("--events", type=int, default=1000)
    p_bench.add_argument("--updates", type=int, default=100)
    p_bench.add_argument("--out", type=Path, default=Path("benchmarks/latest_report.json"))

    p_search = sub.add_parser("search", help="Run hybrid RAG query against LanceDB")
    p_search.add_argument("query", type=str)
    p_search.add_argument("--region", type=str, default=None)
    p_search.add_argument("--top-k", type=int, default=5)

    args = parser.parse_args()
    if args.command == "run-pipeline":
        print(json.dumps(cmd_run_pipeline(args.events, args.duplicate_rate), indent=2))
    elif args.command == "benchmark":
        print(json.dumps(cmd_benchmark(args.events, args.updates, args.out), indent=2))
    elif args.command == "search":
        _, _, vector_index = _init_stack()
        hits = vector_index.hybrid_search(args.query, top_k=args.top_k, region=args.region)
        print(json.dumps([h.model_dump() for h in hits], indent=2))


if __name__ == "__main__":
    main()
