"""Model Context Protocol (MCP) server exposing Lakehouse Gold SQL + Hybrid RAG."""

from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from streaming_lakehouse_rag.config import get_settings
from streaming_lakehouse_rag.lakehouse.iceberg_pipeline import IcebergLakehouse
from streaming_lakehouse_rag.rag.embeddings import build_embedder
from streaming_lakehouse_rag.rag.vector_store import IncrementalVectorIndex

mcp = FastMCP("streaming-lakehouse-rag")


def _get_lakehouse() -> IcebergLakehouse:
    s = get_settings()
    return IcebergLakehouse(
        warehouse_dir=s.resolve_path(s.warehouse_dir),
        duckdb_path=s.resolve_path(s.duckdb_path),
        dbt_project_dir=s.resolve_path(s.dbt_project_dir),
    )


def _get_vector_index() -> IncrementalVectorIndex:
    s = get_settings()
    embedder = build_embedder(dim=s.embedding_dim, openai_api_key=s.openai_api_key)
    return IncrementalVectorIndex(
        db_dir=s.resolve_path(s.lancedb_dir),
        embedder=embedder,
    )


@mcp.tool()
def search_market_intelligence(
    query: str,
    region: str | None = None,
    sku: str | None = None,
    top_k: int = 5,
) -> list[dict]:
    """Search live retail market bulletins via LanceDB hybrid (Vector + BM25) RRF retrieval."""
    hits = _get_vector_index().hybrid_search(query, top_k=top_k, region=region, sku=sku)
    return [h.model_dump() for h in hits]


@mcp.tool()
def query_gold_anomalies(region: str | None = None, limit: int = 10) -> list[dict]:
    """Query dbt-materialized Gold SKU anomaly metrics (price volatility, stockouts, incidents)."""
    return _get_lakehouse().query_gold_anomalies(region=region, limit=limit)


@mcp.tool()
def get_lakehouse_dq_status() -> dict:
    """Return latest Apache Iceberg Bronze-to-Silver parity and Data Quality metrics."""
    return _get_lakehouse().run_dq_checks().model_dump()


if __name__ == "__main__":
    mcp.run()
