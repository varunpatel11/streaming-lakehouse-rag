"""PySpark Structured Streaming job for Kafka -> Apache Iceberg Bronze & Silver."""

from __future__ import annotations

import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MARKET_EVENT_SPARK_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("sku", StringType(), False),
        StructField("product_name", StringType(), False),
        StructField("category", StringType(), False),
        StructField("region", StringType(), False),
        StructField("retailer", StringType(), False),
        StructField("price_usd", DoubleType(), False),
        StructField("inventory_units", IntegerType(), False),
        StructField("event_type", StringType(), False),
        StructField("bulletin_text", StringType(), False),
        StructField("event_ts", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
        StructField("source_url", StringType(), False),
    ]
)


def build_spark_session(
    app_name: str = "streaming-lakehouse-rag",
    warehouse_dir: str = "warehouse/iceberg",
    rest_uri: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured with Apache Iceberg extensions."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    )
    if rest_uri:
        builder = builder.config("spark.sql.catalog.lakehouse.type", "rest").config(
            "spark.sql.catalog.lakehouse.uri", rest_uri
        )
    else:
        builder = builder.config("spark.sql.catalog.lakehouse.type", "hadoop").config(
            "spark.sql.catalog.lakehouse.warehouse", warehouse_dir
        )
    return builder.getOrCreate()


def deduplicate_events_df(df: DataFrame) -> DataFrame:
    """Apply deterministic latest-wins deduplication keyed by event_id."""
    return (
        df.withColumn("event_date", F.to_date("event_ts"))
        .orderBy(F.col("updated_at").desc())
        .dropDuplicates(["event_id"])
    )


def run_kafka_to_iceberg_stream(
    bootstrap_servers: str = "localhost:19092",
    topic: str = "retail.market.events",
    checkpoint_dir: str = "warehouse/checkpoints/silver_market_events",
    rest_uri: str | None = None,
) -> None:
    """Stream JSON events from Kafka/Redpanda into Iceberg Silver with watermarking."""
    spark = build_spark_session(rest_uri=rest_uri)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.silver.market_events (
            event_id STRING,
            sku STRING,
            product_name STRING,
            category STRING,
            region STRING,
            retailer STRING,
            price_usd DOUBLE,
            inventory_units INT,
            event_type STRING,
            bulletin_text STRING,
            event_ts TIMESTAMP,
            updated_at TIMESTAMP,
            source_url STRING,
            event_date DATE
        )
        USING iceberg
        PARTITIONED BY (region, event_date)
        """
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_stream = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), MARKET_EVENT_SPARK_SCHEMA).alias("data")
        )
        .select("data.*")
        .withColumn("event_date", F.to_date("event_ts"))
        .withWatermark("event_ts", "15 minutes")
        .dropDuplicates(["event_id"])
    )

    def upsert_microbatch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        deduped = deduplicate_events_df(batch_df)
        deduped.createOrReplaceTempView("incoming_events")
        spark.sql(
            """
            MERGE INTO lakehouse.silver.market_events AS target
            USING incoming_events AS source
            ON target.event_id = source.event_id
            WHEN MATCHED AND source.updated_at >= target.updated_at THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    query = (
        parsed_stream.writeStream.foreachBatch(upsert_microbatch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="5 seconds")
        .start()
    )
    query.awaitTermination()
