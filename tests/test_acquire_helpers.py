import importlib.util
import os
import sys
import zipfile
from pathlib import Path

os.environ.setdefault("BUCKET_NAME", "test-bucket")
os.environ.setdefault("SOURCE_URL", "https://example.com/source.zip")
os.environ.setdefault("LEDGER_TABLE", "test-ledger")
os.environ.setdefault("SNS_TOPIC_ARN", "arn:aws:sns:eu-central-1:123456789012:test")
os.environ.setdefault("AWS_DEFAULT_REGION", "eu-central-1")
os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")

MODULE_PATH = Path(__file__).resolve().parents[1] / "lambdas/acquire/handler.py"
spec = importlib.util.spec_from_file_location("acquire_handler", MODULE_PATH)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


def test_source_filename():
    assert module.source_filename("https://example.com/data.zip") == "data.zip"
    assert module.source_filename("https://example.com/download") == "source.zip"


def test_extract_single_csv(tmp_path):
    zip_path = tmp_path / "input.zip"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.writestr("nested/data.csv", "a,b\n1,2\n")
    output, member = module.extract_single_csv(zip_path, tmp_path)
    assert member == "nested/data.csv"
    assert output.name == "data.csv"
    assert output.read_text() == "a,b\n1,2\n"


def test_extract_rejects_multiple_csvs(tmp_path):
    zip_path = tmp_path / "input.zip"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.writestr("a.csv", "a\n")
        archive.writestr("b.csv", "b\n")
    try:
        module.extract_single_csv(zip_path, tmp_path)
    except ValueError as exc:
        assert "Expected one CSV" in str(exc)
    else:
        raise AssertionError("Expected ValueError")
