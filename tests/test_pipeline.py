"""Unit and integration tests for the AWS Serverless Banking ETL pipeline.

All tests run 100% locally and free using ``moto`` (``mock_aws``) with zero
real AWS API calls.
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
import pytest
from moto import mock_aws

from lambdas.ingest_transactions.handler import lambda_handler as ingest_handler
from lambdas.query_kpis.handler import lambda_handler as query_handler
from scripts.run_local_demo import run_demo

RAW_BUCKET = "test-raw-bucket"
CURATED_BUCKET = "test-curated-bucket"
DDB_TABLE = "banking_channel_kpis"
REGION = "us-east-1"


def _make_s3_event(bucket: str, key: str) -> dict[str, Any]:
    return {
        "Records": [
            {
                "eventSource": "aws:s3",
                "eventName": "ObjectCreated:Put",
                "s3": {
                    "bucket": {"name": bucket},
                    "object": {"key": key},
                },
            }
        ]
    }


@pytest.fixture()
def aws_env(monkeypatch: pytest.MonkeyPatch):
    """Spin up clean in-memory S3 buckets and DynamoDB table per test."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("CURATED_BUCKET", CURATED_BUCKET)
    monkeypatch.setenv("DDB_TABLE_NAME", DDB_TABLE)

    with mock_aws():
        s3 = boto3.client("s3", region_name=REGION)
        s3.create_bucket(Bucket=RAW_BUCKET)
        s3.create_bucket(Bucket=CURATED_BUCKET)

        ddb = boto3.client("dynamodb", region_name=REGION)
        ddb.create_table(
            TableName=DDB_TABLE,
            KeySchema=[
                {"AttributeName": "channel", "KeyType": "HASH"},
                {"AttributeName": "tx_date", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "channel", "AttributeType": "S"},
                {"AttributeName": "tx_date", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        yield s3, boto3.resource("dynamodb", region_name=REGION).Table(DDB_TABLE)


def test_valid_json_ingestion_to_curated_s3_and_dynamodb(aws_env):
    """Valid JSON records land in Hive-partitioned S3 and aggregate in DynamoDB."""
    s3, table = aws_env
    batch = [
        {
            "tx_id": "TX-001",
            "timestamp": "2026-04-10T08:30:00Z",
            "channel": "app",
            "amount_cop": 150000.50,
            "status": "APPROVED",
            "latency_ms": 120,
        },
        {
            "tx_id": "TX-002",
            "timestamp": "2026-04-10T09:15:00Z",
            "channel": "APP",
            "amount_cop": 50000.25,
            "status": "FAILED",
            "latency_ms": 280,
        },
    ]
    s3.put_object(Bucket=RAW_BUCKET, Key="raw/batch_01.json", Body=json.dumps(batch).encode("utf-8"))

    res = ingest_handler(_make_s3_event(RAW_BUCKET, "raw/batch_01.json"))
    assert res["statusCode"] == 200
    assert res["body"]["valid_records"] == 2
    assert res["body"]["quarantined_records"] == 0
    assert "curated/year=2026/month=04/day=10/batch_01.jsonl" in res["body"]["curated_keys"]

    # Verify curated S3 object contents
    curated_obj = s3.get_object(
        Bucket=CURATED_BUCKET, Key="curated/year=2026/month=04/day=10/batch_01.jsonl"
    )
    lines = [json.loads(line) for line in curated_obj["Body"].read().decode("utf-8").splitlines()]
    assert len(lines) == 2
    assert lines[0]["channel"] == "APP"
    assert lines[0]["tx_date"] == "2026-04-10"

    # Verify DynamoDB KPI item with Decimal precision
    item = table.get_item(Key={"channel": "APP", "tx_date": "2026-04-10"})["Item"]
    assert item["tx_count"] == Decimal("2")
    assert item["failed_count"] == Decimal("1")
    assert item["total_amount_cop"] == Decimal("200000.75")
    assert item["avg_latency_ms"] == Decimal("200.00")


def test_csv_ingestion_and_atomic_kpi_accumulation(aws_env):
    """Multiple batches for the same (channel, tx_date) accumulate atomically."""
    s3, table = aws_env
    csv_1 = (
        "tx_id,timestamp,channel,amount_cop,status,latency_ms\n"
        "TX-101,2026-04-11T10:00:00Z,WEB,100000,APPROVED,100\n"
    )
    csv_2 = (
        "tx_id,timestamp,channel,amount_cop,status,latency_ms\n"
        "TX-102,2026-04-11T11:00:00Z,WEB,250000,FAILED,400\n"
        "TX-103,2026-04-11T12:00:00Z,WEB,150000,APPROVED,100\n"
    )
    s3.put_object(Bucket=RAW_BUCKET, Key="raw/web_part1.csv", Body=csv_1.encode("utf-8"))
    s3.put_object(Bucket=RAW_BUCKET, Key="raw/web_part2.csv", Body=csv_2.encode("utf-8"))

    ingest_handler(_make_s3_event(RAW_BUCKET, "raw/web_part1.csv"))
    ingest_handler(_make_s3_event(RAW_BUCKET, "raw/web_part2.csv"))

    item = table.get_item(Key={"channel": "WEB", "tx_date": "2026-04-11"})["Item"]
    assert item["tx_count"] == Decimal("3")
    assert item["failed_count"] == Decimal("1")
    assert item["total_amount_cop"] == Decimal("500000.00")
    # Exact average: (100 + 400 + 100) / 3 = 200.00
    assert item["avg_latency_ms"] == Decimal("200.00")


def test_malformed_records_routed_to_quarantine(aws_env):
    """Invalid records are quarantined with error reasons without blocking valid rows."""
    s3, table = aws_env
    batch = [
        {
            "tx_id": "TX-VALID",
            "timestamp": "2026-04-10T14:00:00Z",
            "channel": "POS",
            "amount_cop": 80000,
            "status": "APPROVED",
            "latency_ms": 150,
        },
        {
            "tx_id": "TX-NEG-AMT",
            "timestamp": "2026-04-10T14:01:00Z",
            "channel": "POS",
            "amount_cop": -500,
            "status": "APPROVED",
            "latency_ms": 150,
        },
        {
            "tx_id": "TX-BAD-CH",
            "timestamp": "2026-04-10T14:02:00Z",
            "channel": "CRYPTO",
            "amount_cop": 50000,
            "status": "APPROVED",
            "latency_ms": 150,
        },
        {
            "tx_id": "TX-BAD-TS",
            "timestamp": "invalid-date",
            "channel": "ATM",
            "amount_cop": 50000,
            "status": "APPROVED",
            "latency_ms": -5,
        },
    ]
    s3.put_object(Bucket=RAW_BUCKET, Key="raw/mixed.json", Body=json.dumps(batch).encode("utf-8"))

    res = ingest_handler(_make_s3_event(RAW_BUCKET, "raw/mixed.json"))
    assert res["body"]["valid_records"] == 1
    assert res["body"]["quarantined_records"] == 3
    assert res["body"]["quarantine_keys"] == ["quarantine/mixed_quarantine.jsonl"]

    q_obj = s3.get_object(Bucket=CURATED_BUCKET, Key="quarantine/mixed_quarantine.jsonl")
    q_rows = [json.loads(line) for line in q_obj["Body"].read().decode("utf-8").splitlines()]
    assert len(q_rows) == 3
    assert all(len(row["errors"]) >= 1 for row in q_rows)

    item = table.get_item(Key={"channel": "POS", "tx_date": "2026-04-10"})["Item"]
    assert item["tx_count"] == Decimal("1")


def test_idempotency_and_within_batch_deduplication(aws_env):
    """Duplicate tx_ids are quarantined and duplicate S3 deliveries are skipped."""
    s3, table = aws_env
    batch = [
        {
            "tx_id": "TX-DUP-1",
            "timestamp": "2026-04-10T15:00:00Z",
            "channel": "ATM",
            "amount_cop": 200000,
            "status": "APPROVED",
            "latency_ms": 300,
        },
        {
            "tx_id": "TX-DUP-1",
            "timestamp": "2026-04-10T15:00:00Z",
            "channel": "ATM",
            "amount_cop": 200000,
            "status": "APPROVED",
            "latency_ms": 300,
        },
    ]
    s3.put_object(Bucket=RAW_BUCKET, Key="raw/dup_test.json", Body=json.dumps(batch).encode("utf-8"))
    event = _make_s3_event(RAW_BUCKET, "raw/dup_test.json")

    first_res = ingest_handler(event)
    assert first_res["body"]["valid_records"] == 1
    assert first_res["body"]["quarantined_records"] == 1

    # Simulate S3 at-least-once duplicate event delivery
    second_res = ingest_handler(event)
    assert second_res["body"]["processed_files"] == 0
    assert second_res["body"]["skipped_duplicate_files"] == 1

    # DynamoDB must still reflect only 1 transaction
    item = table.get_item(Key={"channel": "ATM", "tx_date": "2026-04-10"})["Item"]
    assert item["tx_count"] == Decimal("1")
    assert item["total_amount_cop"] == Decimal("200000.00")


def test_query_kpis_lambda_valid_and_invalid_params(aws_env):
    """query_kpis returns 200 with filtered KPIs and 400 on invalid parameters."""
    s3, _ = aws_env
    batch = [
        {
            "tx_id": "TX-Q1",
            "timestamp": "2026-04-10T09:00:00Z",
            "channel": "APP",
            "amount_cop": 120000,
            "status": "APPROVED",
            "latency_ms": 110,
        },
        {
            "tx_id": "TX-Q2",
            "timestamp": "2026-04-10T10:00:00Z",
            "channel": "WEB",
            "amount_cop": 300000,
            "status": "FAILED",
            "latency_ms": 250,
        },
    ]
    s3.put_object(Bucket=RAW_BUCKET, Key="raw/query_seed.json", Body=json.dumps(batch).encode("utf-8"))
    ingest_handler(_make_s3_event(RAW_BUCKET, "raw/query_seed.json"))

    # Query specific channel
    res_app = query_handler({"queryStringParameters": {"channel": "APP"}})
    assert res_app["statusCode"] == 200
    body_app = json.loads(res_app["body"])
    assert body_app["count"] == 1
    assert body_app["kpis"][0]["channel"] == "APP"
    assert body_app["kpis"][0]["total_amount_cop"] == 120000.0

    # Query all channels
    res_all = query_handler({"queryStringParameters": None})
    assert res_all["statusCode"] == 200
    assert json.loads(res_all["body"])["count"] == 2

    # Invalid channel -> 400
    res_bad_ch = query_handler({"queryStringParameters": {"channel": "UNKNOWN"}})
    assert res_bad_ch["statusCode"] == 400
    assert "Invalid channel" in json.loads(res_bad_ch["body"])["error"]

    # Invalid date -> 400
    res_bad_date = query_handler({"queryStringParameters": {"channel": "APP", "date": "10-04-2026"}})
    assert res_bad_date["statusCode"] == 400
    assert "Invalid date" in json.loads(res_bad_date["body"])["error"]


def test_end_to_end_local_demo_flow(tmp_path: Path):
    """End-to-end local demo produces expected totals and writes JSON report."""
    report_file = tmp_path / "demo_output.json"
    report = run_demo(output_path=report_file)

    assert report_file.exists()
    assert report["totals"]["total_input_records"] == 126
    assert report["totals"]["total_valid_records"] == 120
    assert report["totals"]["total_quarantined_records"] == 6
    assert report["totals"]["duplicate_events_skipped"] == 1
    assert report["api_query_all_kpis"]["count"] == 8  # 4 channels x 2 dates
    assert report["api_query_app_only"]["count"] == 2  # APP x 2 dates
