"""Apache Iceberg Medallion Lakehouse (Bronze -> Silver), DQ gates, and DuckDB sync."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.expressions import In
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    NestedField,
    StringType,
    TimestamptzType,
)

from streaming_lakehouse_rag.schemas import DQReport, MarketEvent

ICEBERG_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "sku", StringType(), required=True),
    NestedField(3, "product_name", StringType(), required=True),
    NestedField(4, "category", StringType(), required=True),
    NestedField(5, "region", StringType(), required=True),
    NestedField(6, "retailer", StringType(), required=True),
    NestedField(7, "price_usd", DoubleType(), required=True),
    NestedField(8, "inventory_units", IntegerType(), required=True),
    NestedField(9, "event_type", StringType(), required=True),
    NestedField(10, "bulletin_text", StringType(), required=True),
    NestedField(11, "event_ts", TimestamptzType(), required=True),
    NestedField(12, "updated_at", TimestamptzType(), required=True),
    NestedField(13, "source_url", StringType(), required=True),
)

ARROW_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("sku", pa.string(), nullable=False),
        pa.field("product_name", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("retailer", pa.string(), nullable=False),
        pa.field("price_usd", pa.float64(), nullable=False),
        pa.field("inventory_units", pa.int32(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("bulletin_text", pa.string(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("source_url", pa.string(), nullable=False),
    ]
)


def events_to_arrow(events: list[MarketEvent]) -> pa.Table:
    """Convert validated MarketEvents into a strict PyArrow Table matching Iceberg schema."""
    rows = [evt.model_dump() for evt in events]
    return pa.Table.from_pylist(rows, schema=ARROW_SCHEMA)


def deduplicate_latest(events: list[MarketEvent]) -> list[MarketEvent]:
    """Keep the latest event state per event_id ordered by updated_at."""
    latest_by_id: dict[str, MarketEvent] = {}
    for evt in events:
        existing = latest_by_id.get(evt.event_id)
        if existing is None or evt.updated_at >= existing.updated_at:
            latest_by_id[evt.event_id] = evt
    return list(latest_by_id.values())


class IcebergLakehouse:
    """Manages Bronze/Silver Apache Iceberg tables, CDC reads, DQ checks, and Gold DuckDB/dbt."""

    def __init__(self, warehouse_dir: Path, duckdb_path: Path, dbt_project_dir: Path) -> None:
        self.warehouse_dir = warehouse_dir.resolve()
        self.iceberg_dir = self.warehouse_dir / "iceberg"
        self.catalog_db = self.warehouse_dir / "iceberg_catalog.db"
        self.duckdb_path = duckdb_path.resolve()
        self.dbt_project_dir = dbt_project_dir.resolve()

        self.warehouse_dir.mkdir(parents=True, exist_ok=True)
        self.iceberg_dir.mkdir(parents=True, exist_ok=True)

        self.catalog = SqlCatalog(
            "lakehouse",
            **{
                "uri": f"sqlite:///{self.catalog_db}",
                "warehouse": f"file://{self.iceberg_dir}",
            },
        )
        self._ensure_tables()

    def _ensure_tables(self) -> None:
        for ns in ("bronze", "silver"):
            try:
                self.catalog.create_namespace(ns)
            except NamespaceAlreadyExistsError:
                pass

        partition_spec = PartitionSpec(
            PartitionField(
                source_id=5,
                field_id=1000,
                transform=IdentityTransform(),
                name="region",
            )
        )

        for identifier in ("bronze.market_events", "silver.market_events"):
            try:
                self.catalog.load_table(identifier)
            except NoSuchTableError:
                self.catalog.create_table(
                    identifier=identifier,
                    schema=ICEBERG_SCHEMA,
                    partition_spec=partition_spec,
                )

    @property
    def bronze_table(self):
        return self.catalog.load_table("bronze.market_events")

    @property
    def silver_table(self):
        return self.catalog.load_table("silver.market_events")

    def current_silver_snapshot_id(self) -> int:
        snap = self.silver_table.current_snapshot()
        return int(snap.snapshot_id) if snap is not None else 0

    def ingest_batch(self, events: list[MarketEvent]) -> dict[str, int]:
        """Append raw events to Bronze and idempotently merge latest state into Silver."""
        if not events:
            return {
                "bronze_appended": 0,
                "silver_upserted": 0,
                "silver_snapshot_id": self.current_silver_snapshot_id(),
            }

        bronze_arrow = events_to_arrow(events)
        self.bronze_table.append(bronze_arrow)

        deduped_incoming = deduplicate_latest(events)
        incoming_ids = [e.event_id for e in deduped_incoming]

        silver = self.silver_table
        existing_snap = silver.current_snapshot()
        if existing_snap is None:
            silver.append(events_to_arrow(deduped_incoming))
        else:
            existing_matching = silver.scan(row_filter=In("event_id", incoming_ids)).to_arrow()
            if existing_matching.num_rows == 0:
                silver.append(events_to_arrow(deduped_incoming))
            else:
                existing_by_id = {
                    row["event_id"]: MarketEvent.model_validate(row)
                    for row in existing_matching.to_pylist()
                }
                for inc in deduped_incoming:
                    prev = existing_by_id.get(inc.event_id)
                    if prev is None or inc.updated_at >= prev.updated_at:
                        existing_by_id[inc.event_id] = inc
                merged_arrow = events_to_arrow(list(existing_by_id.values()))
                silver.overwrite(merged_arrow, overwrite_filter=In("event_id", incoming_ids))

        return {
            "bronze_appended": len(events),
            "silver_upserted": len(deduped_incoming),
            "silver_snapshot_id": self.current_silver_snapshot_id(),
        }

    def read_silver_events(self, since_snapshot_id: int | None = None) -> list[MarketEvent]:
        """Read Silver Iceberg records, optionally filtered to changes since a snapshot."""
        silver = self.silver_table
        current_snap = silver.current_snapshot()
        if current_snap is None:
            return []

        if since_snapshot_id is None or since_snapshot_id == 0:
            arrow_tbl = silver.scan().to_arrow()
            return [MarketEvent.model_validate(r) for r in arrow_tbl.to_pylist()]

        if int(current_snap.snapshot_id) == since_snapshot_id:
            return []

        # Compare target snapshot against previous snapshot to extract changed/new event_ids
        prev_tbl = silver.scan(snapshot_id=since_snapshot_id).to_arrow()
        curr_tbl = silver.scan().to_arrow()

        prev_versions = {
            row["event_id"]: row["updated_at"]
            for row in prev_tbl.select(["event_id", "updated_at"]).to_pylist()
        }
        changed: list[MarketEvent] = []
        for row in curr_tbl.to_pylist():
            prev_ts = prev_versions.get(row["event_id"])
            if prev_ts is None or row["updated_at"] > prev_ts:
                changed.append(MarketEvent.model_validate(row))
        return changed

    def run_dq_checks(self) -> DQReport:
        """Run automated Data Quality & Bronze-to-Silver key parity checks."""
        bronze = self.bronze_table
        silver = self.silver_table

        bronze_tbl = (
            bronze.scan().to_arrow()
            if bronze.current_snapshot() is not None
            else pa.Table.from_pylist([], schema=ARROW_SCHEMA)
        )
        silver_tbl = (
            silver.scan().to_arrow()
            if silver.current_snapshot() is not None
            else pa.Table.from_pylist([], schema=ARROW_SCHEMA)
        )

        total_bronze = bronze_tbl.num_rows
        total_silver = silver_tbl.num_rows
        unique_bronze_ids = (
            len(set(bronze_tbl["event_id"].to_pylist())) if total_bronze > 0 else 0
        )
        unique_silver_ids = (
            len(set(silver_tbl["event_id"].to_pylist())) if total_silver > 0 else 0
        )

        null_violations = 0
        negative_violations = 0
        if total_silver > 0:
            for col_name in ("event_id", "sku", "region", "bulletin_text"):
                null_violations += int(silver_tbl[col_name].null_count)
            neg_prices = pc.sum(pc.less(silver_tbl["price_usd"], 0.0)).as_py() or 0
            neg_inv = pc.sum(pc.less(silver_tbl["inventory_units"], 0)).as_py() or 0
            negative_violations = int(neg_prices) + int(neg_inv)

        key_parity_ratio = (
            round(unique_silver_ids / unique_bronze_ids, 4) if unique_bronze_ids > 0 else 1.0
        )
        passed = (
            total_silver == unique_silver_ids
            and key_parity_ratio == 1.0
            and null_violations == 0
            and negative_violations == 0
        )
        return DQReport(
            total_bronze_rows=total_bronze,
            total_silver_rows=total_silver,
            unique_event_ids=unique_silver_ids,
            duplicates_removed=max(0, total_bronze - total_silver),
            null_violations=null_violations,
            negative_value_violations=negative_violations,
            key_parity_ratio=key_parity_ratio,
            passed=passed,
        )

    def sync_to_duckdb_and_run_dbt(self) -> dict[str, int | bool]:
        """Materialize Silver Iceberg snapshot into DuckDB and execute dbt Gold models + tests."""
        silver_tbl = (
            self.silver_table.scan().to_arrow()
            if self.silver_table.current_snapshot() is not None
            else pa.Table.from_pylist([], schema=ARROW_SCHEMA)
        )

        self.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(self.duckdb_path)) as con:
            con.register("silver_arrow_view", silver_tbl)
            con.execute(
                "CREATE OR REPLACE TABLE silver_market_events AS SELECT * FROM silver_arrow_view"
            )

        dbt_bin = Path(sys.executable).parent / "dbt"
        dbt_cmd = str(dbt_bin) if dbt_bin.exists() else (shutil.which("dbt") or "dbt")
        env = {
            "PATH": f"{Path(sys.executable).parent}:/usr/local/bin:/usr/bin:/bin",
            "SLR_DUCKDB_PATH": str(self.duckdb_path),
            "DBT_PROFILES_DIR": str(self.dbt_project_dir),
        }

        run_proc = subprocess.run(
            [dbt_cmd, "run", "--project-dir", str(self.dbt_project_dir)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if run_proc.returncode != 0:
            raise RuntimeError(f"dbt run failed:\n{run_proc.stdout}\n{run_proc.stderr}")

        test_proc = subprocess.run(
            [dbt_cmd, "test", "--project-dir", str(self.dbt_project_dir)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if test_proc.returncode != 0:
            raise RuntimeError(f"dbt test failed:\n{test_proc.stdout}\n{test_proc.stderr}")

        with duckdb.connect(str(self.duckdb_path), read_only=True) as con:
            gold_anomalies = con.execute("SELECT COUNT(*) FROM fct_sku_anomalies").fetchone()[0]
            gold_health = con.execute("SELECT COUNT(*) FROM dim_product_health").fetchone()[0]

        return {
            "dbt_passed": True,
            "fct_sku_anomalies_rows": int(gold_anomalies),
            "dim_product_health_rows": int(gold_health),
        }

    def query_gold_anomalies(self, region: str | None = None, limit: int = 10) -> list[dict]:
        """Query top SKU anomaly rows from the dbt-materialized Gold mart."""
        if not self.duckdb_path.exists():
            return []
        with duckdb.connect(str(self.duckdb_path), read_only=True) as con:
            if region:
                rows = con.execute(
                    """
                    SELECT sku, region, category, total_events, low_stock_events,
                           incident_events, min_price_usd, max_price_usd, avg_price_usd,
                           price_stddev_usd, min_inventory_units
                    FROM fct_sku_anomalies
                    WHERE region = ?
                    ORDER BY incident_events DESC, low_stock_events DESC, price_stddev_usd DESC
                    LIMIT ?
                    """,
                    [region, limit],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT sku, region, category, total_events, low_stock_events,
                           incident_events, min_price_usd, max_price_usd, avg_price_usd,
                           price_stddev_usd, min_inventory_units
                    FROM fct_sku_anomalies
                    ORDER BY incident_events DESC, low_stock_events DESC, price_stddev_usd DESC
                    LIMIT ?
                    """,
                    [limit],
                ).fetchall()
            cols = [
                "sku",
                "region",
                "category",
                "total_events",
                "low_stock_events",
                "incident_events",
                "min_price_usd",
                "max_price_usd",
                "avg_price_usd",
                "price_stddev_usd",
                "min_inventory_units",
            ]
            return [dict(zip(cols, r, strict=True)) for r in rows]
