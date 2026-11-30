# streaming-lakehouse-rag

**Real-Time Streaming Medallion Lakehouse + Incremental AI/RAG Serving Platform**

`streaming-lakehouse-rag` combines a fault-tolerant **Kafka/Redpanda -> PySpark -> Apache Iceberg -> dbt (DuckDB)** streaming lakehouse with an **incremental Change-Data-Capture (CDC) LanceDB vector/FTS index**, a **Model Context Protocol (MCP)** agent server, and an **automated RAG + latency evaluation harness**.

---

## Architecture

```mermaid
flowchart LR
    P["Event Producer<br/>(Kafka / Local NDJSON)"] --> B["Apache Iceberg Bronze<br/>(Raw Append Log)"]
    B -->|"Watermarked Dedup +<br/>Latest-Wins Merge"| S["Apache Iceberg Silver<br/>(Partitioned by Region)"]
    S -->|"Automated DQ Gate<br/>(Key Parity + Null/Bounds)"| D["dbt + DuckDB Gold<br/>(fct_sku_anomalies, dim_product_health)"]
    S -->|"Snapshot CDC Delta<br/>(Changed Rows Only)"| L["LanceDB Vector + Tantivy FTS<br/>(Hybrid RRF Retrieval)"]
    D --> API["FastAPI &amp; MCP Server"]
    L --> API
    API --> EVAL["Automated RAG + CDC<br/>Benchmark Harness"]
```

---

## Key Engineering Highlights

- **Idempotent Medallion Lakehouse (Apache Iceberg):** Raw events land in `bronze.market_events`, then merge into `silver.market_events` with deterministic `updated_at` latest-wins deduplication and Iceberg snapshot tracking.
- **Automated Data Quality & Parity Gate:** Verifies `1.0` Bronze-to-Silver unique key parity, zero null key violations, and non-negative numeric bounds on every batch.
- **Incremental CDC Vector Sync (Zero Full Re-Indexing):** Compares Iceberg snapshots (`since_snapshot_id`) to extract only newly added or updated events, avoiding expensive full-table re-embedding.
- **Hybrid Retrieval (Dense Vector + BM25 FTS + RRF):** Combines LanceDB cosine vector search with Tantivy full-text search via Reciprocal Rank Fusion (`1 / (60 + rank)`), returning metadata-filtered citations tied to `event_id`, `source_url`, and `iceberg_snapshot_id`.
- **Gold Analytics via dbt + DuckDB:** Materializes `stg_market_events`, `fct_sku_anomalies`, and `dim_product_health` with schema/uniqueness/accepted-values `dbt test` assertions.
- **MCP + FastAPI Serving:** Exposes `search_market_intelligence`, `query_gold_anomalies`, and `get_lakehouse_dq_status` over both REST (`/rag/ask`, `/analytics/anomalies`, `/dq`) and Model Context Protocol (`mcp`).

---

## Quickstart (Local)

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Run unit & integration tests (Iceberg, dbt, Spark, LanceDB, FastAPI, MCP)
pytest -v

# Run end-to-end streaming pipeline (500 events, 15% injected duplicates)
slr run-pipeline --events 500 --duplicate-rate 0.15

# Run reproducible RAG + CDC speedup benchmark
slr benchmark --events 1000 --updates 100

# Start FastAPI server or MCP stdio server
uvicorn streaming_lakehouse_rag.api:app --reload --port 8000
python -m streaming_lakehouse_rag.mcp_server
```

### Full Distributed Stack (Docker Compose)

```bash
docker compose up -d --build
```

Includes **Redpanda** (Kafka-compatible broker), **MinIO** (S3 object storage), **Iceberg REST Catalog**, and the **FastAPI** serving container.

---

## Benchmarks (Verified Local Run)

Measured via `slr benchmark --events 2000 --updates 100` (2,300 raw events including 300 duplicates, 100 incremental CDC updates, deterministic 256-dim local hybrid embeddings):

| Metric | Measured Result |
| --- | --- |
| Bronze -> Silver Iceberg Ingest Throughput | **22,209.1 events/sec** (2,300 raw -> 2,000 unique in `0.104s`) |
| Automated DQ & Key Parity Gate | **100%** (`key_parity_ratio = 1.0`, 0 null/bounds violations, `dbt test` green) |
| CDC Incremental vs. Full Re-index | **6.66x faster** (`34.54 ms` vs `229.99 ms`, **95.0%** fewer chunks embedded) |
| Hybrid RAG Retrieval (Vector + BM25 RRF) | **Recall@5: 1.00**, **MRR@5: 1.00**, **Citation Groundedness: 1.00** (24 queries) |
| Hybrid Search Latency | **p50: 8.84 ms** / **p95: 9.98 ms** |

Reproduce locally with `make bench` (outputs `benchmarks/latest_report.json`).
