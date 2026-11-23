"""Tests for LanceDB incremental vector indexing, hybrid RAG, evals, API, and MCP tools."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from streaming_lakehouse_rag import api as api_module
from streaming_lakehouse_rag import mcp_server
from streaming_lakehouse_rag.evals import run_rag_and_cdc_benchmark
from streaming_lakehouse_rag.lakehouse.iceberg_pipeline import IcebergLakehouse
from streaming_lakehouse_rag.rag.embeddings import build_embedder
from streaming_lakehouse_rag.rag.vector_store import IncrementalVectorIndex
from streaming_lakehouse_rag.stream.producer import generate_market_events


def _dbt_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "dbt_project"


def test_incremental_lancedb_hybrid_search_and_evals(tmp_path: Path) -> None:
    lakehouse = IcebergLakehouse(
        warehouse_dir=tmp_path / "warehouse",
        duckdb_path=tmp_path / "warehouse" / "analytics.duckdb",
        dbt_project_dir=_dbt_dir(),
    )
    embedder = build_embedder(dim=256)
    vector_index = IncrementalVectorIndex(db_dir=tmp_path / "lancedb", embedder=embedder)

    events = generate_market_events(120, duplicate_rate=0.1, seed=21)
    ingest_res = lakehouse.ingest_batch(events)
    silver = lakehouse.read_silver_events()
    sync_res = vector_index.upsert_incremental(
        silver, snapshot_id=ingest_res["silver_snapshot_id"]
    )
    assert sync_res["chunks_upserted"] == 120

    report = run_rag_and_cdc_benchmark(lakehouse, vector_index, update_batch_size=15, top_k=5)
    assert report.queries_evaluated > 0
    assert report.recall_at_k >= 0.75
    assert report.citation_groundedness == 1.0
    assert report.incremental_chunks_embedded == 15
    assert report.full_chunks_embedded == 120
    assert report.embedding_work_saved_pct > 80.0


def test_fastapi_and_mcp_endpoints(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("SLR_WAREHOUSE_DIR", str(tmp_path / "warehouse"))
    monkeypatch.setenv("SLR_DUCKDB_PATH", str(tmp_path / "warehouse" / "analytics.duckdb"))
    monkeypatch.setenv("SLR_LANCEDB_DIR", str(tmp_path / "lancedb"))
    api_module._components.cache_clear()

    client = TestClient(api_module.app)
    events = generate_market_events(40, duplicate_rate=0.1, seed=33)
    resp = client.post("/events/ingest", json=[e.model_dump(mode="json") for e in events])
    assert resp.status_code == 200
    body = resp.json()
    assert body["dq"]["passed"] is True
    assert body["vector_sync"]["chunks_upserted"] == 40

    # Sync dbt Gold tables so analytics + MCP tools have Gold tables ready
    _, lakehouse, _ = api_module._components()
    lakehouse.sync_to_duckdb_and_run_dbt()

    ask_resp = client.post(
        "/rag/ask",
        json={"query": "AeroPulse Wireless Earbuds Pro incident or price", "top_k": 3},
    )
    assert ask_resp.status_code == 200
    ask_data = ask_resp.json()
    assert len(ask_data["citations"]) >= 1
    assert ask_data["citations"][0]["iceberg_snapshot_id"] > 0

    anomalies_resp = client.get("/analytics/anomalies?limit=3")
    assert anomalies_resp.status_code == 200
    assert len(anomalies_resp.json()["anomalies"]) == 3

    # Verify MCP server tool wrappers directly
    mcp_hits = mcp_server.search_market_intelligence("AeroPulse Wireless Earbuds Pro", top_k=2)
    assert len(mcp_hits) >= 1
    mcp_dq = mcp_server.get_lakehouse_dq_status()
    assert mcp_dq["passed"] is True
    mcp_gold = mcp_server.query_gold_anomalies(limit=2)
    assert len(mcp_gold) == 2

    api_module._components.cache_clear()
