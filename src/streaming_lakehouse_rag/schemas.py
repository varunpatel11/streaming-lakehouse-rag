"""Typed domain schemas for streaming events, DQ gates, and RAG responses."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

Region = Literal["US", "EU", "ANZ", "LATAM"]
EventType = Literal["price_change", "stock_update", "incident_bulletin", "launch_note"]


class MarketEvent(BaseModel):
    """Unified structured + unstructured event emitted onto the streaming bus."""

    event_id: str
    sku: str
    product_name: str
    category: str
    region: Region
    retailer: str
    price_usd: float = Field(ge=0.0)
    inventory_units: int = Field(ge=0)
    event_type: EventType
    bulletin_text: str = Field(min_length=10)
    event_ts: datetime
    updated_at: datetime
    source_url: str


class DQReport(BaseModel):
    """Automated Data Quality and Bronze-to-Silver parity report."""

    total_bronze_rows: int
    total_silver_rows: int
    unique_event_ids: int
    duplicates_removed: int
    null_violations: int
    negative_value_violations: int
    key_parity_ratio: float
    passed: bool


class SearchHit(BaseModel):
    """Grounded hybrid RAG search result tied back to Iceberg snapshot lineage."""

    chunk_id: str
    event_id: str
    sku: str
    region: str
    category: str
    retailer: str
    score: float
    text: str
    source_url: str
    iceberg_snapshot_id: int


class EvalReport(BaseModel):
    """Automated RAG + Streaming pipeline evaluation report."""

    queries_evaluated: int
    recall_at_k: float
    mrr_at_k: float
    citation_groundedness: float
    p50_search_ms: float
    p95_search_ms: float
    incremental_chunks_embedded: int
    full_chunks_embedded: int
    embedding_work_saved_pct: float
    incremental_index_ms: float
    full_reindex_ms: float
    incremental_speedup_x: float
