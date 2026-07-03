"""Continuous Glue Streaming consumer: Amazon MSK to bronze Iceberg."""

from __future__ import annotations

import logging
import sys

from awsglue.context import GlueContext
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
        "GLUE_DATABASE",
        "BRONZE_TABLE",
        "KAFKA_CONNECTION_NAME",
        "KAFKA_TOPIC",
        "CHECKPOINT_LOCATION",
        "MAX_OFFSETS_PER_TRIGGER",
        "WINDOW_SIZE",
    ],
)

BUSINESS_COLUMNS = [
    "region",
    "country",
    "item_type",
    "sales_channel",
    "order_priority",
    "order_date",
    "order_id",
    "ship_date",
    "units_sold",
    "unit_price",
    "unit_cost",
    "total_revenue",
    "total_cost",
    "total_profit",
]

EVENT_SCHEMA = ", ".join(
    [
        "key STRING",
        "event_id STRING",
        "source_file STRING",
        "source_checksum STRING",
        "produced_at STRING",
    ]
    + [f"{column} STRING" for column in BUSINESS_COLUMNS]
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(ARGS["JOB_NAME"], ARGS)

TABLE = f"glue_catalog.{ARGS['GLUE_DATABASE']}.{ARGS['BRONZE_TABLE']}"
LOCATION = f"s3://{ARGS['BUCKET_NAME']}/bronze/"


def ensure_table() -> None:
    columns = ",\n    ".join([f"{name} STRING" for name in BUSINESS_COLUMNS])
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            {columns},
            _event_id STRING,
            _source_file STRING,
            _source_checksum STRING,
            _produced_at TIMESTAMP,
            _kafka_timestamp TIMESTAMP,
            _ingested_at TIMESTAMP,
            _bronze_batch_id BIGINT
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        LOCATION '{LOCATION}'
        TBLPROPERTIES (
            'format-version'='2',
            'write.format.default'='parquet',
            'write.parquet.compression-codec'='zstd',
            'write.target-file-size-bytes'='268435456'
        )
        """
    )


def process_batch(batch_df, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        LOGGER.info("Batch %s is empty", batch_id)
        return

    ensure_table()
    output = (
        batch_df.select(*BUSINESS_COLUMNS, "event_id", "source_file", "source_checksum", "produced_at", "__src_timestamp")
        .withColumnRenamed("event_id", "_event_id")
        .withColumnRenamed("source_file", "_source_file")
        .withColumnRenamed("source_checksum", "_source_checksum")
        .withColumn("_produced_at", F.to_timestamp("produced_at"))
        .drop("produced_at")
        .withColumnRenamed("__src_timestamp", "_kafka_timestamp")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_bronze_batch_id", F.lit(batch_id).cast("long"))
    )
    output.writeTo(TABLE).append()
    LOGGER.info("Committed batch %s with %s records", batch_id, output.count())


stream_df = glue_context.create_data_frame.from_options(
    connection_type="kafka",
    connection_options={
        "connectionName": ARGS["KAFKA_CONNECTION_NAME"],
        "topicName": ARGS["KAFKA_TOPIC"],
        "startingOffsets": "earliest",
        "classification": "json",
        "inferSchema": "false",
        "schema": EVENT_SCHEMA,
        "addRecordTimestamp": "true",
        "emitConsumerLagMetrics": "true",
        "maxOffsetsPerTrigger": ARGS["MAX_OFFSETS_PER_TRIGGER"],
        "minPartitions": "6",
    },
)

glue_context.forEachBatch(
    frame=stream_df,
    batch_function=process_batch,
    options={
        "windowSize": ARGS["WINDOW_SIZE"],
        "checkpointLocation": ARGS["CHECKPOINT_LOCATION"],
        "batchMaxRetries": "3",
    },
)
job.commit()
