"""Incremental LanceDB vector store with hybrid (Vector + BM25 FTS) RRF retrieval."""

from __future__ import annotations

import json
import time
from pathlib import Path

import lancedb
import pyarrow as pa
from lancedb.index import FTS

from streaming_lakehouse_rag.rag.embeddings import BaseEmbedder
from streaming_lakehouse_rag.schemas import MarketEvent, SearchHit


def chunk_event(event: MarketEvent, chunk_size: int = 320, overlap: int = 48) -> list[dict]:
    """Split an event's bulletin into contextualized overlapping text chunks."""
    header = (
        f"[{event.region} | {event.retailer} | {event.sku} | "
        f"{event.product_name} | {event.event_type}] "
    )
    body = event.bulletin_text.strip()
    if len(body) <= chunk_size:
        slices = [body]
    else:
        slices = []
        step = max(1, chunk_size - overlap)
        for start in range(0, len(body), step):
            slices.append(body[start : start + chunk_size])
            if start + chunk_size >= len(body):
                break

    chunks = []
    for idx, text_slice in enumerate(slices):
        chunks.append(
            {
                "chunk_id": f"{event.event_id}::c{idx}",
                "event_id": event.event_id,
                "sku": event.sku,
                "region": event.region,
                "category": event.category,
                "retailer": event.retailer,
                "event_type": event.event_type,
                "text": f"{header}{text_slice}",
                "source_url": event.source_url,
                "updated_at": event.updated_at.isoformat(),
            }
        )
    return chunks


class IncrementalVectorIndex:
    """Manages incremental CDC updates and hybrid retrieval on LanceDB."""

    TABLE_NAME = "market_bulletins"

    def __init__(self, db_dir: Path, embedder: BaseEmbedder) -> None:
        self.db_dir = db_dir.resolve()
        self.db_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.db_dir / "cdc_watermark.json"
        self.embedder = embedder
        self.db = lancedb.connect(str(self.db_dir))

    def _schema(self) -> pa.Schema:
        return pa.schema(
            [
                pa.field("chunk_id", pa.string()),
                pa.field("event_id", pa.string()),
                pa.field("sku", pa.string()),
                pa.field("region", pa.string()),
                pa.field("category", pa.string()),
                pa.field("retailer", pa.string()),
                pa.field("event_type", pa.string()),
                pa.field("text", pa.string()),
                pa.field("source_url", pa.string()),
                pa.field("updated_at", pa.string()),
                pa.field("iceberg_snapshot_id", pa.int64()),
                pa.field("vector", pa.list_(pa.float32(), self.embedder.dim)),
            ]
        )

    def load_last_snapshot_id(self) -> int:
        if not self.state_path.exists():
            return 0
        data = json.loads(self.state_path.read_text(encoding="utf-8"))
        return int(data.get("last_iceberg_snapshot_id", 0))

    def save_last_snapshot_id(self, snapshot_id: int) -> None:
        self.state_path.write_text(
            json.dumps({"last_iceberg_snapshot_id": int(snapshot_id)}, indent=2),
            encoding="utf-8",
        )

    def _build_records(self, events: list[MarketEvent], snapshot_id: int) -> list[dict]:
        chunk_rows: list[dict] = []
        for evt in events:
            chunk_rows.extend(chunk_event(evt))
        if not chunk_rows:
            return []

        vectors = self.embedder.embed_texts([r["text"] for r in chunk_rows])
        for row, vec in zip(chunk_rows, vectors, strict=True):
            row["iceberg_snapshot_id"] = int(snapshot_id)
            row["vector"] = vec.tolist()
        return chunk_rows

    def _ensure_fts_index(self, table) -> None:
        table.create_index("text", config=FTS(), replace=True)

    def upsert_incremental(
        self,
        changed_events: list[MarketEvent],
        *,
        snapshot_id: int,
    ) -> dict[str, float | int]:
        """Incrementally delete/re-insert only changed events and refresh FTS index."""
        t0 = time.perf_counter()
        if not changed_events:
            self.save_last_snapshot_id(snapshot_id)
            return {"chunks_upserted": 0, "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2)}

        records = self._build_records(changed_events, snapshot_id)
        if not self.db.table_exists([self.TABLE_NAME]):
            table = self.db.create_table(self.TABLE_NAME, data=records, schema=self._schema())
        else:
            table = self.db.open_table(self.TABLE_NAME)
            changed_ids = sorted({e.event_id for e in changed_events})
            quoted = ", ".join(f"'{eid}'" for eid in changed_ids)
            table.delete(f"event_id IN ({quoted})")
            table.add(records)

        self._ensure_fts_index(table)
        self.save_last_snapshot_id(snapshot_id)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return {"chunks_upserted": len(records), "elapsed_ms": round(elapsed_ms, 2)}

    def rebuild_full(
        self,
        all_events: list[MarketEvent],
        *,
        snapshot_id: int,
    ) -> dict[str, float | int]:
        """Drop and rebuild the full vector + FTS index (used for baseline benchmarking)."""
        t0 = time.perf_counter()
        records = self._build_records(all_events, snapshot_id)
        table = self.db.create_table(
            self.TABLE_NAME,
            data=records,
            schema=self._schema(),
            mode="overwrite",
        )
        self._ensure_fts_index(table)
        self.save_last_snapshot_id(snapshot_id)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return {"chunks_indexed": len(records), "elapsed_ms": round(elapsed_ms, 2)}

    def hybrid_search(
        self,
        query: str,
        *,
        top_k: int = 5,
        region: str | None = None,
        sku: str | None = None,
    ) -> list[SearchHit]:
        """Hybrid dense vector + Tantivy BM25 search fused with Reciprocal Rank Fusion."""
        if not self.db.table_exists([self.TABLE_NAME]):
            return []

        table = self.db.open_table(self.TABLE_NAME)
        filters: list[str] = []
        if region:
            filters.append(f"region = '{region}'")
        if sku:
            filters.append(f"sku = '{sku}'")
        where_clause = " AND ".join(filters) if filters else None

        q_vec = self.embedder.embed_texts([query])[0].tolist()
        candidate_k = max(top_k * 3, 15)

        vec_q = table.search(q_vec, query_type="vector").limit(candidate_k)
        if where_clause:
            vec_q = vec_q.where(where_clause)
        vec_rows = vec_q.to_list()

        fts_q = table.search(query, query_type="fts").limit(candidate_k)
        if where_clause:
            fts_q = fts_q.where(where_clause)
        fts_rows = fts_q.to_list()

        rrf_scores: dict[str, float] = {}
        rows_by_id: dict[str, dict] = {}
        k_rrf = 60.0

        for rank, row in enumerate(vec_rows, start=1):
            cid = row["chunk_id"]
            rows_by_id[cid] = row
            rrf_scores[cid] = rrf_scores.get(cid, 0.0) + 1.0 / (k_rrf + rank)

        for rank, row in enumerate(fts_rows, start=1):
            cid = row["chunk_id"]
            rows_by_id[cid] = row
            rrf_scores[cid] = rrf_scores.get(cid, 0.0) + 1.0 / (k_rrf + rank)

        ranked = sorted(rrf_scores.items(), key=lambda kv: kv[1], reverse=True)[:top_k]
        hits: list[SearchHit] = []
        for cid, score in ranked:
            row = rows_by_id[cid]
            hits.append(
                SearchHit(
                    chunk_id=row["chunk_id"],
                    event_id=row["event_id"],
                    sku=row["sku"],
                    region=row["region"],
                    category=row["category"],
                    retailer=row["retailer"],
                    score=round(score, 6),
                    text=row["text"],
                    source_url=row["source_url"],
                    iceberg_snapshot_id=int(row["iceberg_snapshot_id"]),
                )
            )
        return hits
