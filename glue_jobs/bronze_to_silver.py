"""Incremental bronze-to-silver Iceberg MERGE with replay metrics."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

LOGGER = logging.getLogger(__name__)
LOGGER.setLevel(logging.INFO)

ARGS = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "BUCKET_NAME",
        "GLUE_DATABASE",
        "BRONZE_TABLE",
        "SILVER_TABLE",
        "QUARANTINE_TABLE",
        "LEDGER_TABLE",
        "SNS_TOPIC_ARN",
        "AWS_REGION",
    ],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(ARGS["JOB_NAME"], ARGS)

ledger = boto3.resource("dynamodb", region_name=ARGS["AWS_REGION"]).Table(ARGS["LEDGER_TABLE"])
sns = boto3.client("sns", region_name=ARGS["AWS_REGION"])

BRONZE = f"glue_catalog.{ARGS['GLUE_DATABASE']}.{ARGS['BRONZE_TABLE']}"
SILVER = f"glue_catalog.{ARGS['GLUE_DATABASE']}.{ARGS['SILVER_TABLE']}"
QUARANTINE = f"glue_catalog.{ARGS['GLUE_DATABASE']}.{ARGS['QUARANTINE_TABLE']}"
WATERMARK_KEY = "__silver_watermark__"


def notify(status: str, metrics: dict) -> None:
    try:
        sns.publish(
            TopicArn=ARGS["SNS_TOPIC_ARN"],
            Subject=f"IATA bronze-to-silver {status}"[:100],
            Message=json.dumps({"stage": "bronze_to_silver", "status": status, **metrics}, default=str, indent=2),
        )
    except Exception:
        LOGGER.exception("SNS notification failed")


def watermark() -> str | None:
    item = ledger.get_item(Key={"checksum_sha256": WATERMARK_KEY}, ConsistentRead=True).get("Item", {})
    return item.get("last_ingested_at")


def save_watermark(value: str) -> None:
    ledger.put_item(
        Item={
            "checksum_sha256": WATERMARK_KEY,
            "status": "SYSTEM",
            "last_ingested_at": value,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
    )


def ensure_tables() -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER} (
            region STRING,
            country STRING,
            item_type STRING,
            sales_channel STRING,
            order_priority STRING,
            order_date DATE,
            order_id STRING,
            ship_date DATE,
            units_sold INT,
            unit_price DECIMAL(18,2),
            unit_cost DECIMAL(18,2),
            total_revenue DECIMAL(20,2),
            total_cost DECIMAL(20,2),
            total_profit DECIMAL(20,2),
            region_is_synthetic BOOLEAN,
            _event_id STRING,
            _source_file STRING,
            _source_checksum STRING,
            _kafka_timestamp TIMESTAMP,
            _ingested_at TIMESTAMP,
            _transformed_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (years(order_date))
        LOCATION 's3://{ARGS['BUCKET_NAME']}/silver/'
        TBLPROPERTIES (
            'format-version'='2',
            'write.format.default'='parquet',
            'write.parquet.compression-codec'='zstd',
            'write.target-file-size-bytes'='268435456'
        )
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE} (
            event_id STRING,
            order_id STRING,
            source_file STRING,
            reason STRING,
            raw_record STRING,
            _quarantined_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(_quarantined_at))
        LOCATION 's3://{ARGS['BUCKET_NAME']}/quarantine/'
        TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')
        """
    )


def main() -> dict:
    try:
        incoming = spark.read.format("iceberg").load(BRONZE)
    except Exception as exc:
        LOGGER.info("Bronze table is not available yet: %s", exc)
        return {"input_bronze_rows": 0, "reason": "bronze table not created"}

    previous = watermark()
    if previous:
        incoming = incoming.filter(F.col("_ingested_at") > F.to_timestamp(F.lit(previous)))

    incoming = incoming.cache()
    input_count = incoming.count()
    if input_count == 0:
        return {"input_bronze_rows": 0, "watermark": previous}

    max_ingested_at = incoming.agg(F.max("_ingested_at").alias("max_ts")).first()["max_ts"]

    exact = incoming.dropDuplicates(["_event_id"]).cache()
    exact_count = exact.count()
    exact_replays_removed = input_count - exact_count

    typed = (
        exact.withColumn("order_date_typed", F.to_date("order_date", "M/d/yyyy"))
        .withColumn("ship_date_typed", F.to_date("ship_date", "M/d/yyyy"))
        .withColumn("units_sold_typed", F.col("units_sold").cast("int"))
        .withColumn("unit_price_typed", F.col("unit_price").cast("decimal(18,2)"))
        .withColumn("unit_cost_typed", F.col("unit_cost").cast("decimal(18,2)"))
        .withColumn("total_revenue_typed", F.col("total_revenue").cast("decimal(20,2)"))
        .withColumn("total_cost_typed", F.col("total_cost").cast("decimal(20,2)"))
        .withColumn("total_profit_typed", F.col("total_profit").cast("decimal(20,2)"))
    )

    invalid_condition = (
        F.col("order_id").isNull()
        | (F.trim("order_id") == "")
        | F.col("order_date_typed").isNull()
        | F.col("units_sold_typed").isNull()
        | F.col("unit_price_typed").isNull()
        | F.col("unit_cost_typed").isNull()
    )

    quarantine = (
        typed.filter(invalid_condition)
        .select(
            F.col("_event_id").alias("event_id"),
            "order_id",
            F.col("_source_file").alias("source_file"),
            F.lit("missing_or_invalid_required_field").alias("reason"),
            F.to_json(F.struct(*[F.col(name) for name in incoming.columns])).alias("raw_record"),
            F.current_timestamp().alias("_quarantined_at"),
        )
    )
    quarantined_count = quarantine.count()

    valid = typed.filter(~invalid_condition)
    order_window = Window.partitionBy("order_id").orderBy(
        F.col("_kafka_timestamp").desc_nulls_last(),
        F.col("_ingested_at").desc(),
        F.col("_event_id").desc(),
    )
    deduplicated = valid.withColumn("_rank", F.row_number().over(order_window)).filter(F.col("_rank") == 1).drop("_rank")
    deduplicated_count = deduplicated.count()
    business_duplicates_removed = valid.count() - deduplicated_count

    missing_region = F.col("region").isNull() | (F.trim("region") == "")
    silver_rows = (
        deduplicated.select(
            F.when(missing_region, F.lit("UNKNOWN")).otherwise(F.trim("region")).alias("region"),
            F.trim("country").alias("country"),
            F.trim("item_type").alias("item_type"),
            F.trim("sales_channel").alias("sales_channel"),
            F.trim("order_priority").alias("order_priority"),
            F.col("order_date_typed").alias("order_date"),
            F.trim("order_id").alias("order_id"),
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
            "_kafka_timestamp",
            "_ingested_at",
            F.current_timestamp().alias("_transformed_at"),
        )
    )

    ensure_tables()

    if quarantined_count:
        quarantine.createOrReplaceTempView("quarantine_updates")
        spark.sql(
            f"""
            MERGE INTO {QUARANTINE} target
            USING quarantine_updates source
            ON target.event_id = source.event_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    if deduplicated_count:
        silver_rows.createOrReplaceTempView("silver_updates")
        spark.sql(
            f"""
            MERGE INTO {SILVER} target
            USING silver_updates source
            ON target.order_id = source.order_id
            WHEN MATCHED AND source._ingested_at >= target._ingested_at THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    save_watermark(max_ingested_at.isoformat())
    return {
        "input_bronze_rows": input_count,
        "exact_replays_removed": exact_replays_removed,
        "business_duplicates_removed": business_duplicates_removed,
        "invalid_rows_quarantined": quarantined_count,
        "silver_rows_merged": deduplicated_count,
        "watermark": max_ingested_at.isoformat(),
    }


try:
    metrics = main()
    LOGGER.info("Silver metrics: %s", metrics)
    notify("SUCCEEDED", metrics)
    job.commit()
except Exception as exc:
    LOGGER.exception("bronze_to_silver failed")
    notify("FAILED", {"error": str(exc)})
    raise
