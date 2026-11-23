"""Automated RAG retrieval quality, groundedness, and CDC vs full re-index benchmarks."""

from __future__ import annotations

import statistics
import time
from datetime import UTC, datetime, timedelta

from streaming_lakehouse_rag.lakehouse.iceberg_pipeline import IcebergLakehouse
from streaming_lakehouse_rag.rag.vector_store import IncrementalVectorIndex
from streaming_lakehouse_rag.schemas import EvalReport, MarketEvent
from streaming_lakehouse_rag.stream.producer import CATALOG, RETAILERS_BY_REGION


def build_golden_eval_cases(events: list[MarketEvent]) -> list[tuple[str, str | None, str]]:
    """Build deterministic (query, region_filter, expected_event_id) retrieval probes."""
    probes: list[tuple[str, str | None, str]] = []
    for idx, evt in enumerate(events):
        # Target distinct incident details without leaking event_id into the query
        tail = evt.bulletin_text.split(": ", 1)[-1]
        query = f"{evt.product_name} {evt.retailer} {tail}"
        probes.append((query, evt.region, evt.event_id))
        if idx + 1 >= 24:
            break
    return probes


def run_rag_and_cdc_benchmark(
    lakehouse: IcebergLakehouse,
    vector_index: IncrementalVectorIndex,
    *,
    update_batch_size: int = 50,
    top_k: int = 5,
) -> EvalReport:
    """Evaluate retrieval Recall@K, MRR@K, citation groundedness, latency, and CDC speedup."""
    all_silver = lakehouse.read_silver_events()
    if not all_silver:
        raise RuntimeError("Silver Iceberg table is empty; ingest events before running evals.")

    # 1. Measure full rebuild baseline on current Silver state
    snap_before = lakehouse.current_silver_snapshot_id()
    full_stats = vector_index.rebuild_full(all_silver, snapshot_id=snap_before)
    full_reindex_ms = float(full_stats["elapsed_ms"])

    # 2. Emit a small CDC update batch and measure incremental Iceberg -> LanceDB sync
    now = datetime.now(UTC)
    update_events: list[MarketEvent] = []
    for idx in range(update_batch_size):
        sku, prod, cat, price = CATALOG[idx % len(CATALOG)]
        region = list(RETAILERS_BY_REGION.keys())[idx % 4]
        retailer = RETAILERS_BY_REGION[region][0]
        eid = f"evt-cdc-{idx:05d}"
        update_events.append(
            MarketEvent(
                event_id=eid,
                sku=sku,
                product_name=prod,
                category=cat,
                region=region,
                retailer=retailer,
                price_usd=round(price * 0.92, 2),
                inventory_units=12,
                event_type="incident_bulletin",
                bulletin_text=(
                    f"CDC live alert for {prod} ({sku}) at {retailer} ({region}): "
                    f"schema drift mitigation verified with idempotent backfill #{idx}."
                ),
                event_ts=now + timedelta(seconds=idx),
                updated_at=now + timedelta(seconds=idx),
                source_url=f"https://feeds.example.com/{region.lower()}/{sku.lower()}/{eid}",
            )
        )

    ingest_res = lakehouse.ingest_batch(update_events)
    new_snap = int(ingest_res["silver_snapshot_id"])
    changed_events = lakehouse.read_silver_events(since_snapshot_id=snap_before)
    inc_stats = vector_index.upsert_incremental(changed_events, snapshot_id=new_snap)
    incremental_index_ms = float(inc_stats["elapsed_ms"])

    # 3. Evaluate Hybrid RAG retrieval quality & p50/p95 latency
    silver_after = lakehouse.read_silver_events()
    silver_urls = {e.event_id: e.source_url for e in silver_after}
    probes = build_golden_eval_cases(update_events)

    recall_hits = 0
    reciprocal_ranks: list[float] = []
    grounded_checks = 0
    total_citations = 0
    latencies_ms: list[float] = []

    for query, region, expected_eid in probes:
        t0 = time.perf_counter()
        hits = vector_index.hybrid_search(query, top_k=top_k, region=region)
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)

        hit_ids = [h.event_id for h in hits]
        if expected_eid in hit_ids:
            recall_hits += 1
            rank = hit_ids.index(expected_eid) + 1
            reciprocal_ranks.append(1.0 / rank)
        else:
            reciprocal_ranks.append(0.0)

        for h in hits:
            total_citations += 1
            if silver_urls.get(h.event_id) == h.source_url and h.iceberg_snapshot_id > 0:
                grounded_checks += 1

    sorted_lat = sorted(latencies_ms)
    p50_ms = statistics.median(sorted_lat)
    p95_idx = min(len(sorted_lat) - 1, int(round(0.95 * (len(sorted_lat) - 1))))
    p95_ms = sorted_lat[p95_idx]

    full_chunks = int(full_stats["chunks_indexed"])
    inc_chunks = int(inc_stats["chunks_upserted"])
    saved_pct = round((1.0 - (inc_chunks / max(full_chunks, 1))) * 100.0, 2)
    speedup = round(full_reindex_ms / max(incremental_index_ms, 0.01), 2)
    return EvalReport(
        queries_evaluated=len(probes),
        recall_at_k=round(recall_hits / len(probes), 4),
        mrr_at_k=round(sum(reciprocal_ranks) / len(probes), 4),
        citation_groundedness=round(grounded_checks / max(total_citations, 1), 4),
        p50_search_ms=round(p50_ms, 2),
        p95_search_ms=round(p95_ms, 2),
        incremental_chunks_embedded=inc_chunks,
        full_chunks_embedded=full_chunks,
        embedding_work_saved_pct=saved_pct,
        incremental_index_ms=round(incremental_index_ms, 2),
        full_reindex_ms=round(full_reindex_ms, 2),
        incremental_speedup_x=speedup,
    )
