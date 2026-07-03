"""Batch producer: publish newly landed CSV rows to Amazon MSK."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

LOGGER = logging.getLogger(__name__)
LOGGER.setLevel(logging.INFO)

ARGS = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "BUCKET_NAME",
        "LEDGER_TABLE",
        "KAFKA_CONNECTION_NAME",
        "KAFKA_TOPIC",
        "SNS_TOPIC_ARN",
        "AWS_REGION",
    ],
)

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

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(ARGS["JOB_NAME"], ARGS)

dynamodb = boto3.resource("dynamodb", region_name=ARGS["AWS_REGION"])
ledger = dynamodb.Table(ARGS["LEDGER_TABLE"])
sns = boto3.client("sns", region_name=ARGS["AWS_REGION"])


def pending_files() -> list[dict]:
    items: list[dict] = []
    scan_args = {
        "FilterExpression": "#status = :landed",
        "ExpressionAttributeNames": {"#status": "status"},
        "ExpressionAttributeValues": {":landed": "LANDED"},
    }
    while True:
        response = ledger.scan(**scan_args)
        items.extend(response.get("Items", []))
        if "LastEvaluatedKey" not in response:
            break
        scan_args["ExclusiveStartKey"] = response["LastEvaluatedKey"]
    return items


def normalize_csv(path: str, checksum: str):
    frame = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", "UTF-8")
        .csv(path)
    )
    for source, target in COLUMN_MAP.items():
        frame = frame.withColumnRenamed(source, target) if source in frame.columns else frame.withColumn(target, F.lit(None).cast("string"))

    business_columns = list(COLUMN_MAP.values())
    fingerprint_parts = [F.lit(checksum)] + [F.coalesce(F.col(name), F.lit("")) for name in business_columns]
    frame = (
        frame.select(*business_columns)
        .withColumn("event_id", F.sha2(F.concat_ws("||", *fingerprint_parts), 256))
        .withColumn("source_checksum", F.lit(checksum))
        .withColumn("source_file", F.lit(path))
        .withColumn("produced_at", F.current_timestamp().cast("string"))
        .withColumn("key", F.coalesce(F.col("order_id"), F.col("event_id")))
    )
    return frame.select("key", "event_id", "source_file", "source_checksum", "produced_at", *business_columns)


def publish(frame) -> int:
    payload_columns = [column for column in frame.columns if column != "key"]

    kafka_frame = (
        frame.select(
            F.col("key").cast("string").alias("key"),
            F.to_json(
                F.struct(*[F.col(column) for column in payload_columns])
            ).alias("value"),
        )
        .cache()
    )

    try:
        row_count = kafka_frame.count()

        dynamic_frame = DynamicFrame.fromDF(
            kafka_frame,
            glue_context,
            "landing_events",
        )

        glue_context.write_dynamic_frame.from_options(
            frame=dynamic_frame,
            connection_type="kafka",
            connection_options={
                "connectionName": ARGS["KAFKA_CONNECTION_NAME"],
                "topic": ARGS["KAFKA_TOPIC"],
                "classification": "json",
                "acks": "all",
                "enable.idempotence": "true",
                "compression.type": "zstd",
            },
            transformation_ctx="publish_to_msk",
        )

        return row_count
    finally:
        kafka_frame.unpersist()


def mark_published(item: dict, row_count: int) -> None:
    ledger.update_item(
        Key={"checksum_sha256": item["checksum_sha256"]},
        UpdateExpression="SET #status = :published, published_at = :published_at, published_row_count = :row_count",
        ConditionExpression="#status = :landed",
        ExpressionAttributeNames={"#status": "status"},
        ExpressionAttributeValues={
            ":landed": "LANDED",
            ":published": "PUBLISHED",
            ":published_at": datetime.now(timezone.utc).isoformat(),
            ":row_count": row_count,
        },
    )


def notify(status: str, detail: dict) -> None:
    try:
        sns.publish(
            TopicArn=ARGS["SNS_TOPIC_ARN"],
            Subject=f"IATA landing-to-MSK {status}"[:100],
            Message=json.dumps({"stage": "landing_to_msk", "status": status, **detail}, default=str, indent=2),
        )
    except Exception:
        LOGGER.exception("SNS notification failed")


def main() -> None:
    files = pending_files()
    if not files:
        LOGGER.info("No LANDED files are pending publication")
        notify("NOOP", {"pending_files": 0})
        return

    total_rows = 0
    published_files = 0
    for item in files:
        landing_key = item["landing_key"]
        path = f"s3://{ARGS['BUCKET_NAME']}/{landing_key}"
        LOGGER.info("Publishing %s", path)
        frame = normalize_csv(path, item["checksum_sha256"])
        row_count = publish(frame)
        mark_published(item, row_count)
        total_rows += row_count
        published_files += 1

    notify("SUCCEEDED", {"published_files": published_files, "published_rows": total_rows, "topic": ARGS["KAFKA_TOPIC"]})


try:
    main()
    job.commit()
except Exception as exc:
    LOGGER.exception("landing_to_msk failed")
    notify("FAILED", {"error": str(exc)})
    raise
