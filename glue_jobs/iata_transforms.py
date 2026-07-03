"""Pure PySpark transformations shared by AWS Glue jobs and tests.

This module deliberately has no AWS Glue or boto3 imports. It can be tested with a
local Spark session while the job entrypoints keep AWS-specific orchestration.
"""

from __future__ import annotations

from datetime import datetime
from typing import Dict, Optional

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, TimestampType

COLUMN_MAP = {
    "Region": "region",
    "Country": "country",
    "Item Type": "item_type",
    "Sales Channel": "sales_channel",
    "Order Priority": "order_priority",
    "Order Date": "order_date",
    "Order ID": "order_id",
    "Ship Date": "ship_date",
    "Units Sold": "units_sold",
    "Unit Price": "unit_price",
    "Unit Cost": "unit_cost",
    "Total Revenue": "total_revenue",
    "Total Cost": "total_cost",
    "Total Profit": "total_profit",
}

BUSINESS_COLUMNS = list(COLUMN_MAP.values())


def _literal_timestamp(value: Optional[datetime]):
    return F.current_timestamp() if value is None else F.lit(value).cast(TimestampType())


def _column_or_null(frame: DataFrame, candidates: list[str], data_type):
    for name in candidates:
        if name in frame.columns:
            return F.col(name).cast(data_type)
    return F.lit(None).cast(data_type)


def normalize_landing_frame(
    frame: DataFrame,
    checksum: str,
    source_file: str,
    produced_at: Optional[datetime] = None,
) -> DataFrame:
    """Normalize provider CSV columns and create deterministic Kafka events."""

    normalized = frame
    for source, target in COLUMN_MAP.items():
        if source in normalized.columns:
            normalized = normalized.withColumnRenamed(source, target)
        elif target not in normalized.columns:
            normalized = normalized.withColumn(target, F.lit(None).cast(StringType()))

    normalized = normalized.select(
        *[F.col(name).cast(StringType()).alias(name) for name in BUSINESS_COLUMNS]
    )

    fingerprint_parts = [F.lit(checksum)] + [
        F.coalesce(F.col(name), F.lit("")) for name in BUSINESS_COLUMNS
    ]
    normalized = (
        normalized.withColumn(
            "event_id", F.sha2(F.concat_ws("||", *fingerprint_parts), 256)
        )
        .withColumn("source_checksum", F.lit(checksum))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("produced_at", _literal_timestamp(produced_at).cast(StringType()))
        .withColumn(
            "key",
            F.when(
                F.col("order_id").isNotNull()
                & (F.length(F.trim(F.col("order_id"))) > 0),
                F.trim(F.col("order_id")),
            ).otherwise(F.col("event_id")),
        )
    )

    return normalized.select(
        "key",
        "event_id",
        "source_file",
        "source_checksum",
        "produced_at",
        *BUSINESS_COLUMNS,
    )


def map_kafka_to_bronze(
    frame: DataFrame,
    batch_id: int,
    ingested_at: Optional[datetime] = None,
) -> DataFrame:
    """Map a decoded Glue Kafka batch to the append-only bronze schema."""

    selected = frame
    for name in BUSINESS_COLUMNS:
        if name not in selected.columns:
            selected = selected.withColumn(name, F.lit(None).cast(StringType()))

    return selected.select(
        *[F.col(name).cast(StringType()).alias(name) for name in BUSINESS_COLUMNS],
        F.col("event_id").cast(StringType()).alias("_event_id"),
        F.col("source_file").cast(StringType()).alias("_source_file"),
        F.col("source_checksum").cast(StringType()).alias("_source_checksum"),
        F.to_timestamp(F.col("produced_at")).alias("_produced_at"),
        _column_or_null(
            selected, ["__src_partition", "partition"], IntegerType()
        ).alias("_kafka_partition"),
        _column_or_null(selected, ["__src_offset", "offset"], LongType()).alias(
            "_kafka_offset"
        ),
        _column_or_null(
            selected, ["__src_timestamp", "timestamp"], TimestampType()
        ).alias("_kafka_timestamp"),
        _literal_timestamp(ingested_at).alias("_ingested_at"),
        F.lit(batch_id).cast(LongType()).alias("_bronze_batch_id"),
    )


def filter_after_watermark(frame: DataFrame, watermark: Optional[str]) -> DataFrame:
    """Return only rows strictly newer than the committed ingestion watermark."""

    if not watermark:
        return frame
    return frame.filter(F.col("_ingested_at") > F.to_timestamp(F.lit(watermark)))


def _event_order_columns():
    return [
        F.col("_kafka_timestamp").desc_nulls_last(),
        F.col("_kafka_partition").desc_nulls_last(),
        F.col("_kafka_offset").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_event_id").desc_nulls_last(),
    ]


def prepare_silver_batch(
    incoming: DataFrame,
    transformed_at: Optional[datetime] = None,
    quarantined_at: Optional[datetime] = None,
) -> Dict[str, object]:
    """Type, validate and deterministically deduplicate one bronze increment.

    Returns DataFrames for silver and quarantine plus metrics and the maximum
    ingestion timestamp. No AWS calls or table writes are performed here.
    """

    incoming = incoming.cache()
    input_count = incoming.count()
    if input_count == 0:
        return {
            "silver": incoming.limit(0),
            "quarantine": incoming.limit(0),
            "metrics": {
                "input_bronze_rows": 0,
                "exact_replays_removed": 0,
                "business_duplicates_removed": 0,
                "invalid_rows_quarantined": 0,
                "silver_rows_merged": 0,
            },
            "max_ingested_at": None,
        }

    max_ingested_at = incoming.agg(F.max("_ingested_at").alias("max_ts")).first()[
        "max_ts"
    ]

    exact_window = Window.partitionBy("_event_id").orderBy(*_event_order_columns())
    exact = (
        incoming.withColumn("_event_rank", F.row_number().over(exact_window))
        .filter(F.col("_event_rank") == 1)
        .drop("_event_rank")
        .cache()
    )
    exact_count = exact.count()

    typed = (
        exact.withColumn("order_date_typed", F.to_date("order_date", "M/d/yyyy"))
        .withColumn("ship_date_typed", F.to_date("ship_date", "M/d/yyyy"))
        .withColumn("units_sold_typed", F.col("units_sold").cast("int"))
        .withColumn("unit_price_typed", F.col("unit_price").cast("decimal(18,2)"))
        .withColumn("unit_cost_typed", F.col("unit_cost").cast("decimal(18,2)"))
        .withColumn(
            "total_revenue_typed", F.col("total_revenue").cast("decimal(20,2)")
        )
        .withColumn("total_cost_typed", F.col("total_cost").cast("decimal(20,2)"))
        .withColumn(
            "total_profit_typed", F.col("total_profit").cast("decimal(20,2)")
        )
    )

    invalid_condition = (
        F.col("order_id").isNull()
        | (F.length(F.trim(F.col("order_id"))) == 0)
        | F.col("order_date_typed").isNull()
        | F.col("units_sold_typed").isNull()
        | F.col("unit_price_typed").isNull()
        | F.col("unit_cost_typed").isNull()
    )

    quarantine = (
        typed.filter(invalid_condition)
        .select(
            F.col("_event_id").alias("event_id"),
            F.col("order_id"),
            F.col("_source_file").alias("source_file"),
            F.lit("missing_or_invalid_required_field").alias("reason"),
            F.to_json(F.struct(*[F.col(name) for name in incoming.columns])).alias(
                "raw_record"
            ),
            _literal_timestamp(quarantined_at).alias("_quarantined_at"),
        )
        .cache()
    )
    quarantined_count = quarantine.count()

    valid = typed.filter(~invalid_condition).cache()
    valid_count = valid.count()
    order_window = Window.partitionBy(F.trim(F.col("order_id"))).orderBy(
        *_event_order_columns()
    )
    deduplicated = (
        valid.withColumn("_order_rank", F.row_number().over(order_window))
        .filter(F.col("_order_rank") == 1)
        .drop("_order_rank")
        .cache()
    )
    deduplicated_count = deduplicated.count()

    missing_region = F.col("region").isNull() | (
        F.length(F.trim(F.col("region"))) == 0
    )
    silver = deduplicated.select(
        F.when(missing_region, F.lit("UNKNOWN"))
        .otherwise(F.trim(F.col("region")))
        .alias("region"),
        F.trim(F.col("country")).alias("country"),
        F.trim(F.col("item_type")).alias("item_type"),
        F.trim(F.col("sales_channel")).alias("sales_channel"),
        F.trim(F.col("order_priority")).alias("order_priority"),
        F.col("order_date_typed").alias("order_date"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("ship_date_typed").alias("ship_date"),
        F.col("units_sold_typed").alias("units_sold"),
        F.col("unit_price_typed").alias("unit_price"),
        F.col("unit_cost_typed").alias("unit_cost"),
        F.col("total_revenue_typed").alias("total_revenue"),
        F.col("total_cost_typed").alias("total_cost"),
        F.col("total_profit_typed").alias("total_profit"),
        missing_region.alias("region_is_synthetic"),
        "_event_id",
        "_source_file",
        "_source_checksum",
        "_kafka_partition",
        "_kafka_offset",
        "_kafka_timestamp",
        "_ingested_at",
        _literal_timestamp(transformed_at).alias("_transformed_at"),
    )

    metrics = {
        "input_bronze_rows": input_count,
        "exact_replays_removed": input_count - exact_count,
        "business_duplicates_removed": valid_count - deduplicated_count,
        "invalid_rows_quarantined": quarantined_count,
        "silver_rows_merged": deduplicated_count,
    }
    return {
        "silver": silver,
        "quarantine": quarantine,
        "metrics": metrics,
        "max_ingested_at": max_ingested_at,
    }


def merge_silver_frames(existing: DataFrame, updates: DataFrame) -> DataFrame:
    """Model Iceberg MERGE semantics for transformation integration tests.

    The actual Glue job uses MERGE INTO. This pure model verifies that inserts and
    newer updates win deterministically without requiring Iceberg jars locally.
    """

    combined = existing.unionByName(updates, allowMissingColumns=True)
    merge_window = Window.partitionBy("order_id").orderBy(*_event_order_columns())
    return (
        combined.withColumn("_merge_rank", F.row_number().over(merge_window))
        .filter(F.col("_merge_rank") == 1)
        .drop("_merge_rank")
    )
