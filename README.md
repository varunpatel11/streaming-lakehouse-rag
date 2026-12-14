# streaming-lakehouse-rag

[![CI](https://github.com/varunpatel11/streaming-lakehouse-rag/actions/workflows/ci.yml/badge.svg)](https://github.com/varunpatel11/streaming-lakehouse-rag/actions/workflows/ci.yml)

A streaming lakehouse that lands product and market events in Apache Iceberg Bronze and Silver tables, builds Gold models with dbt on DuckDB, and keeps a hybrid search index in LanceDB up to date. The index is refreshed from Iceberg snapshot diffs, so only changed rows are re-embedded instead of the whole table. Results are served through FastAPI and an MCP server, and the full pipeline runs locally and in CI with no cloud services.

## Architecture

```mermaid
flowchart LR
    P["Event producer<br/>Kafka / Redpanda or local NDJSON"] --> B["Iceberg Bronze<br/>raw append log"]
    B -->|"dedup, latest-wins merge"| S["Iceberg Silver<br/>partitioned by region"]
    S -->|"DQ gate"| G["dbt + DuckDB Gold<br/>fct_sku_anomalies, dim_product_health"]
    S -->|"snapshot diff, changed rows only"| L["LanceDB<br/>vector + full-text index"]
    G --> API["FastAPI and MCP server"]
    L --> API
```

## Key features

- **Iceberg Bronze and Silver**: raw events append to `bronze.market_events`. Silver keeps the latest version of each `event_id` by `updated_at`, so replaying a batch does not create duplicates.
- **Spark Structured Streaming job**: reads from Kafka, applies a 15-minute watermark and upserts each micro-batch into Silver with `MERGE INTO`.
- **Data-quality gate**: checks Bronze-to-Silver key parity, null keys and negative numeric values on each batch.
- **Incremental index sync**: compares the current Silver snapshot with the last indexed snapshot and embeds only new or changed events.
- **Hybrid retrieval**: LanceDB vector search and Tantivy full-text search, merged with Reciprocal Rank Fusion. Each hit cites its `event_id`, source URL and Iceberg snapshot.
- **Gold models with dbt**: `stg_market_events`, `fct_sku_anomalies` and `dim_product_health`, with schema, uniqueness and accepted-values tests.
- **Serving**: REST endpoints (`/rag/ask`, `/analytics/anomalies`, `/dq`) and MCP tools (`search_market_intelligence`, `query_gold_anomalies`, `get_lakehouse_dq_status`).

## Quickstart

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Tests (Spark test needs Java 17)
pytest -v

# Run the pipeline: generate 500 events with 15% duplicates, then Bronze -> Silver -> Gold -> index
slr run-pipeline --events 500 --duplicate-rate 0.15

# Run the benchmark (writes benchmarks/latest_report.json)
slr benchmark --events 1000 --updates 100

# Ask a question against the index
slr search "price drop" --top-k 5

# Serve over REST or MCP
uvicorn streaming_lakehouse_rag.api:app --reload --port 8000
python -m streaming_lakehouse_rag.mcp_server
```

`docker compose up -d --build` starts Redpanda (Kafka API), MinIO (S3), an Iceberg REST catalog and the API container.

## Results

`slr benchmark` measures a full index rebuild against an incremental sync after a batch of updates. In the run recorded for this repo (2,000 synthetic events, 100 updated), the incremental sync embedded 95% fewer chunks and finished about 6.7x faster than a full rebuild (35 ms vs 230 ms on a laptop). The same command also reports retrieval recall, MRR and latency. Treat these as smoke checks on synthetic data, not as a retrieval-quality claim. CI runs a smaller version of the benchmark on every push.

## Tech stack

Python 3.12, Apache Iceberg (PyIceberg and Spark catalog), PySpark Structured Streaming, Kafka (Redpanda, confluent-kafka), dbt (dbt-duckdb), DuckDB, PyArrow, LanceDB, Tantivy, FastAPI, MCP, Docker Compose, pytest, ruff, GitHub Actions.

## Design decisions and trade-offs

- **Two ingestion paths, one table layout.** The local path writes Iceberg with PyIceberg and a SQLite catalog, so tests run in seconds without a cluster. The Spark job writes the same Bronze and Silver tables from Kafka for the streaming case. Only the Spark dedup transform is unit-tested. The Kafka path is not exercised in CI and needs the Iceberg and Kafka connector jars at submit time.
- **Latest-wins merge keyed on `event_id`.** Silver overwrites only the affected keys. Replays and duplicates are safe, but a late event with an older `updated_at` is ignored by design.
- **Snapshot diffs instead of a separate CDC feed.** Iceberg snapshots already record what changed, so the index sync needs no extra infrastructure. The cost is a scan of two snapshots per sync, which grows with table size.
- **Deterministic local embeddings.** The default embedder is a feature-hashing model, so CI is reproducible and needs no API key. It is mostly lexical; a hosted embedding model would plug in behind the same interface.
- **Hybrid search with rank fusion.** Full-text search catches exact SKUs and retailer names that vectors miss. RRF merges the two lists without tuning score weights.

## License

MIT. See [LICENSE](LICENSE).
