"""Download, archive, extract, and land the provider file idempotently."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

LOGGER = logging.getLogger()
LOGGER.setLevel(logging.INFO)

BUCKET_NAME = os.environ["BUCKET_NAME"]
SOURCE_URL = os.environ["SOURCE_URL"]
LEDGER_TABLE = os.environ["LEDGER_TABLE"]
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]

s3 = boto3.client("s3")
sns = boto3.client("sns")
ledger = boto3.resource("dynamodb").Table(LEDGER_TABLE)


def lambda_handler(event, context):
    del event, context
    started_at = datetime.now(timezone.utc)

    try:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            zip_path = tmp / "source.zip"
            checksum, size_bytes = download_to_file(SOURCE_URL, zip_path)

            existing = ledger.get_item(
                Key={"checksum_sha256": checksum},
                ConsistentRead=True,
            ).get("Item")
            if existing and existing.get("status") in {"LANDED", "PUBLISHED"}:
                notify(
                    "IATA pipeline acquire SKIPPED",
                    {
                        "stage": "acquire",
                        "status": "SKIPPED",
                        "checksum": checksum,
                        "landing_key": existing.get("landing_key"),
                        "reason": "content checksum already exists",
                    },
                )
                return {"statusCode": 200, "status": "skipped", "checksum": checksum}

            archive_name = source_filename(SOURCE_URL)
            archive_key = f"archive/{checksum}/{archive_name}"
            landing_path, member_name = extract_single_csv(zip_path, tmp)
            landing_key = f"landing/{checksum}/{Path(member_name).name}"

            upload_file(zip_path, archive_key, "application/zip")
            upload_file(landing_path, landing_key, "text/csv")

            item = {
                "checksum_sha256": checksum,
                "status": "LANDED",
                "archive_key": archive_key,
                "landing_key": landing_key,
                "source_url": SOURCE_URL,
                "source_size_bytes": size_bytes,
                "landed_at": started_at.isoformat(),
            }
            try:
                ledger.put_item(
                    Item=item,
                    ConditionExpression="attribute_not_exists(checksum_sha256)",
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
                LOGGER.info("Concurrent acquisition already registered checksum %s", checksum)

            notify(
                "IATA pipeline acquire SUCCEEDED",
                {
                    "stage": "acquire",
                    "status": "SUCCEEDED",
                    "checksum": checksum,
                    "archive_key": archive_key,
                    "landing_key": landing_key,
                    "source_size_bytes": size_bytes,
                },
            )
            return {
                "statusCode": 200,
                "status": "landed",
                "checksum": checksum,
                "archive_key": archive_key,
                "landing_key": landing_key,
            }
    except Exception as exc:
        LOGGER.exception("Acquisition failed")
        notify(
            "IATA pipeline acquire FAILED",
            {"stage": "acquire", "status": "FAILED", "error": str(exc)},
        )
        raise


def download_to_file(url: str, destination: Path) -> tuple[str, int]:
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; IATA-Case-Study/2.0)"},
    )
    digest = hashlib.sha256()
    size_bytes = 0
    with urllib.request.urlopen(request, timeout=180) as response, destination.open("wb") as out:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status} while downloading {url}")
        while chunk := response.read(8 * 1024 * 1024):
            digest.update(chunk)
            out.write(chunk)
            size_bytes += len(chunk)
    return digest.hexdigest(), size_bytes


def extract_single_csv(zip_path: Path, output_dir: Path) -> tuple[Path, str]:
    with zipfile.ZipFile(zip_path) as archive:
        csv_members = [name for name in archive.namelist() if name.lower().endswith(".csv")]
        if not csv_members:
            raise ValueError("The downloaded ZIP contains no CSV file")
        if len(csv_members) > 1:
            raise ValueError(f"Expected one CSV file, found {len(csv_members)}")
        member = csv_members[0]
        destination = output_dir / Path(member).name
        with archive.open(member) as source, destination.open("wb") as target:
            while chunk := source.read(8 * 1024 * 1024):
                target.write(chunk)
    return destination, member


def upload_file(path: Path, key: str, content_type: str) -> None:
    LOGGER.info("Uploading %s to s3://%s/%s", path, BUCKET_NAME, key)
    s3.upload_file(
        str(path),
        BUCKET_NAME,
        key,
        ExtraArgs={"ContentType": content_type, "ServerSideEncryption": "AES256"},
    )


def source_filename(url: str) -> str:
    name = Path(urlparse(url).path).name
    return name if name.lower().endswith(".zip") else "source.zip"


def notify(subject: str, payload: dict) -> None:
    try:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=json.dumps(payload, default=str, indent=2),
        )
    except Exception:
        LOGGER.exception("Notification failed; pipeline result is unchanged")
