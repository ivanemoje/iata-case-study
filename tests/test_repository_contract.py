from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(path: str) -> str:
    return (ROOT / path).read_text()


def test_streaming_path_exists():
    assert (ROOT / "glue_jobs/msk_to_bronze.py").exists()
    assert (ROOT / "glue_jobs/landing_to_msk.py").exists()
    assert not (ROOT / "glue_jobs/zip_to_bronze.py").exists()


def test_acquire_uses_archive_and_landing():
    source = read("lambdas/acquire/handler.py")
    assert 'archive/{checksum}' in source
    assert 'landing/{checksum}' in source
    assert "raw/" not in source


def test_bronze_is_streaming_and_append_only():
    source = read("glue_jobs/msk_to_bronze.py")
    assert "forEachBatch" in source
    assert ".writeTo(TABLE).append()" in source
    assert "PARTITIONED BY (days(_ingested_at))" in source


def test_silver_uses_merge_and_duplicate_metrics():
    source = read("glue_jobs/bronze_to_silver.py")
    assert "MERGE INTO" in source
    assert "exact_replays_removed" in source
    assert "business_duplicates_removed" in source
    assert "PARTITIONED BY (years(order_date))" in source


def test_direct_sns_email_replaces_ses_lambda():
    assert not (ROOT / "lambdas/ses_sender").exists()
    source = read("terraform/modules/notifications/main.tf")
    assert 'protocol  = "email"' in source


def test_msk_and_kafka_topic_are_iac_managed():
    source = read("terraform/modules/msk/main.tf")
    assert "aws_msk_cluster" in source
    assert "aws_msk_topic" in source
    assert "partition_count" in source


def test_no_lambda_glue_trigger_bridge():
    assert not (ROOT / "lambdas/trigger_glue_zip").exists()
    source = read("terraform/modules/eventbridge/main.tf")
    assert "aws_lambda_function" not in source
    assert "glue:NotifyEvent" in source
    assert "workflow_arn" in source
