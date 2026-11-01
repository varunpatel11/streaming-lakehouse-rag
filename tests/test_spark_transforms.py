"""Unit test for PySpark Structured Streaming schema and deduplication transform."""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession

from streaming_lakehouse_rag.lakehouse.spark_streaming_job import (
    MARKET_EVENT_SPARK_SCHEMA,
    deduplicate_events_df,
)


def test_spark_deduplicate_latest_wins() -> None:
    if not os.environ.get("JAVA_HOME") and os.path.exists("/opt/homebrew/opt/openjdk@11"):
        os.environ["JAVA_HOME"] = "/opt/homebrew/opt/openjdk@11"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test-spark-dedup")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        t0 = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
        rows = [
            (
                "evt-001",
                "SKU-101",
                "AeroPulse Earbuds",
                "Electronics",
                "US",
                "Kroger",
                149.99,
                50,
                "stock_update",
                "Initial stock bulletin for AeroPulse Earbuds.",
                t0,
                t0,
                "https://feeds.example.com/us/sku-101/evt-001",
            ),
            (
                "evt-001",
                "SKU-101",
                "AeroPulse Earbuds",
                "Electronics",
                "US",
                "Kroger",
                139.99,
                20,
                "stock_update",
                "Updated stock bulletin for AeroPulse Earbuds.",
                t0,
                t0 + timedelta(minutes=5),
                "https://feeds.example.com/us/sku-101/evt-001",
            ),
        ]
        df = spark.createDataFrame(rows, schema=MARKET_EVENT_SPARK_SCHEMA)
        deduped = deduplicate_events_df(df).collect()
        assert len(deduped) == 1
        assert deduped[0]["inventory_units"] == 20
        assert deduped[0]["price_usd"] == 139.99
    finally:
        spark.stop()
