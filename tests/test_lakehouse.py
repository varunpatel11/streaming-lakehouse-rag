"""Tests for streaming event generation, Apache Iceberg Bronze/Silver, DQ, and dbt Gold."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from streaming_lakehouse_rag.lakehouse.iceberg_pipeline import IcebergLakehouse
from streaming_lakehouse_rag.stream.producer import generate_market_events


def _dbt_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "dbt_project"


def test_idempotent_iceberg_merge_and_cdc_snapshots(tmp_path: Path) -> None:
    lakehouse = IcebergLakehouse(
        warehouse_dir=tmp_path / "warehouse",
        duckdb_path=tmp_path / "warehouse" / "analytics.duckdb",
        dbt_project_dir=_dbt_dir(),
    )

    batch1 = generate_market_events(60, duplicate_rate=0.25, seed=7)
    res1 = lakehouse.ingest_batch(batch1)
    snap1 = res1["silver_snapshot_id"]

    dq1 = lakehouse.run_dq_checks()
    assert dq1.passed is True
    assert dq1.total_silver_rows == 60
    assert dq1.duplicates_removed == res1["bronze_appended"] - 60
    assert dq1.key_parity_ratio == 1.0

    # Re-ingest identical batch + 10 brand new events -> Silver must remain idempotent (70 unique)
    t_later = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    batch2_new = generate_market_events(
        10, duplicate_rate=0.0, seed=99, start_index=1000, base_time=t_later
    )
    updated_first = batch1[0].model_copy(
        update={
            "updated_at": batch1[0].updated_at + timedelta(hours=2),
            "inventory_units": 999,
        }
    )
    res2 = lakehouse.ingest_batch(batch2_new + [updated_first])
    snap2 = res2["silver_snapshot_id"]
    assert snap2 != snap1

    dq2 = lakehouse.run_dq_checks()
    assert dq2.passed is True
    assert dq2.total_silver_rows == 70

    # Incremental CDC read since snap1 must return ONLY the 10 new + 1 updated event = 11
    changed = lakehouse.read_silver_events(since_snapshot_id=snap1)
    assert len(changed) == 11
    by_id = {e.event_id: e for e in changed}
    assert by_id[updated_first.event_id].inventory_units == 999


def test_dbt_gold_models_and_tests(tmp_path: Path) -> None:
    lakehouse = IcebergLakehouse(
        warehouse_dir=tmp_path / "warehouse",
        duckdb_path=tmp_path / "warehouse" / "analytics.duckdb",
        dbt_project_dir=_dbt_dir(),
    )
    events = generate_market_events(80, duplicate_rate=0.15, seed=11)
    lakehouse.ingest_batch(events)

    dbt_res = lakehouse.sync_to_duckdb_and_run_dbt()
    assert dbt_res["dbt_passed"] is True
    assert dbt_res["fct_sku_anomalies_rows"] > 0
    assert dbt_res["dim_product_health_rows"] == 10

    anomalies = lakehouse.query_gold_anomalies(limit=5)
    assert len(anomalies) == 5
    assert {"sku", "region", "avg_price_usd", "incident_events"}.issubset(anomalies[0].keys())
