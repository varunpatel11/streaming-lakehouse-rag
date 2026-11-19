"""FastAPI serving layer for streaming ingestion, Gold analytics, and grounded hybrid RAG."""

from __future__ import annotations

from functools import lru_cache

from fastapi import FastAPI, Query
from pydantic import BaseModel, Field

from streaming_lakehouse_rag.config import Settings, get_settings
from streaming_lakehouse_rag.lakehouse.iceberg_pipeline import IcebergLakehouse
from streaming_lakehouse_rag.rag.embeddings import build_embedder
from streaming_lakehouse_rag.rag.vector_store import IncrementalVectorIndex
from streaming_lakehouse_rag.schemas import DQReport, MarketEvent, SearchHit

app = FastAPI(
    title="Streaming Lakehouse + Incremental AI/RAG API",
    version="0.1.0",
)


class SearchRequest(BaseModel):
    query: str = Field(min_length=2)
    top_k: int = Field(default=5, ge=1, le=20)
    region: str | None = None
    sku: str | None = None


class GroundedAnswerResponse(BaseModel):
    query: str
    answer: str
    citations: list[SearchHit]


@lru_cache(maxsize=1)
def _components() -> tuple[Settings, IcebergLakehouse, IncrementalVectorIndex]:
    settings = get_settings()
    lakehouse = IcebergLakehouse(
        warehouse_dir=settings.resolve_path(settings.warehouse_dir),
        duckdb_path=settings.resolve_path(settings.duckdb_path),
        dbt_project_dir=settings.resolve_path(settings.dbt_project_dir),
    )
    embedder = build_embedder(dim=settings.embedding_dim, openai_api_key=settings.openai_api_key)
    vector_index = IncrementalVectorIndex(
        db_dir=settings.resolve_path(settings.lancedb_dir),
        embedder=embedder,
    )
    return settings, lakehouse, vector_index


@app.get("/health")
def health() -> dict[str, str | int]:
    _, lakehouse, vector_index = _components()
    return {
        "status": "ok",
        "silver_snapshot_id": lakehouse.current_silver_snapshot_id(),
        "indexed_snapshot_id": vector_index.load_last_snapshot_id(),
    }


@app.post("/events/ingest")
def ingest_events(events: list[MarketEvent]) -> dict:
    _, lakehouse, vector_index = _components()
    prev_snap = vector_index.load_last_snapshot_id()
    ingest_stats = lakehouse.ingest_batch(events)
    changed = lakehouse.read_silver_events(since_snapshot_id=prev_snap)
    vec_stats = vector_index.upsert_incremental(
        changed, snapshot_id=ingest_stats["silver_snapshot_id"]
    )
    dq = lakehouse.run_dq_checks()
    return {
        "ingest": ingest_stats,
        "vector_sync": vec_stats,
        "dq": dq.model_dump(),
    }


@app.get("/dq", response_model=DQReport)
def dq_status() -> DQReport:
    _, lakehouse, _ = _components()
    return lakehouse.run_dq_checks()


@app.get("/analytics/anomalies")
def get_anomalies(
    region: str | None = Query(default=None),
    limit: int = Query(default=10, ge=1, le=100),
) -> dict:
    _, lakehouse, _ = _components()
    return {"anomalies": lakehouse.query_gold_anomalies(region=region, limit=limit)}


@app.post("/rag/search", response_model=list[SearchHit])
def rag_search(req: SearchRequest) -> list[SearchHit]:
    _, _, vector_index = _components()
    return vector_index.hybrid_search(
        req.query,
        top_k=req.top_k,
        region=req.region,
        sku=req.sku,
    )


@app.post("/rag/ask", response_model=GroundedAnswerResponse)
def rag_ask(req: SearchRequest) -> GroundedAnswerResponse:
    _, _, vector_index = _components()
    hits = vector_index.hybrid_search(
        req.query,
        top_k=req.top_k,
        region=req.region,
        sku=req.sku,
    )
    if not hits:
        return GroundedAnswerResponse(
            query=req.query,
            answer="No matching bulletins found in the current Lakehouse snapshot.",
            citations=[],
        )

    evidence_lines = [
        f"- [{h.event_id} | {h.region} | {h.retailer} | {h.sku}] {h.text.split('] ', 1)[-1]}"
        for h in hits[:3]
    ]
    summary = (
        f"Top {len(hits[:3])} grounded findings from Iceberg snapshot "
        f"{hits[0].iceberg_snapshot_id}:\n" + "\n".join(evidence_lines)
    )
    return GroundedAnswerResponse(query=req.query, answer=summary, citations=hits)
