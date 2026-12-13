"""Local zero-cost end-to-end demo for the Banco Caribe Digital AWS Serverless ETL.

Uses ``moto`` (``@mock_aws``) to emulate Amazon S3 and Amazon DynamoDB in memory,
generates 100% synthetic banking transaction batches (JSON + CSV) including
intentional malformed and duplicate rows, invokes both Lambda handlers, prints
a summary table, and writes ``reports/demo_output.json``.
"""

from __future__ import annotations

import csv
import io
import json
import os
import random
import sys
from pathlib import Path
from typing import Any

import boto3
from moto import mock_aws

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from lambdas.ingest_transactions.handler import lambda_handler as ingest_handler
from lambdas.query_kpis.handler import lambda_handler as query_handler

RAW_BUCKET = "banco-caribe-raw-local"
CURATED_BUCKET = "banco-caribe-curated-local"
DDB_TABLE = "banking_channel_kpis"
AWS_REGION = "us-east-1"


def _build_synthetic_batches(seed: int = 42) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Generate deterministic synthetic banking batches (JSON for day 1, CSV for day 2)."""
    rng = random.Random(seed)
    channels = ["APP", "WEB", "ATM", "POS"]
    cities = ["CARTAGENA", "BARRANQUILLA", "MEDELLIN", "BOGOTA", "CALI"]
    segments = ["RETAIL", "PYME", "PREFERENCIAL"]

    channel_profiles = {
        "APP": {"amount_range": (25_000, 1_800_000), "latency_range": (90, 320), "fail_prob": 0.06},
        "WEB": {"amount_range": (50_000, 4_500_000), "latency_range": (140, 480), "fail_prob": 0.08},
        "ATM": {"amount_range": (20_000, 1_200_000), "latency_range": (210, 620), "fail_prob": 0.12},
        "POS": {"amount_range": (15_000, 950_000), "latency_range": (110, 390), "fail_prob": 0.05},
    }

    def make_valid_rows(date_str: str, start_idx: int, count: int) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for i in range(count):
            ch = channels[i % len(channels)]
            prof = channel_profiles[ch]
            hour = rng.randint(6, 22)
            minute = rng.randint(0, 59)
            second = rng.randint(0, 59)
            roll = rng.random()
            if roll < prof["fail_prob"]:
                status = "FAILED"
            elif roll < prof["fail_prob"] + 0.03:
                status = "REVERSED"
            else:
                status = "APPROVED"

            amount = round(rng.uniform(*prof["amount_range"]), 2)
            latency = rng.randint(*prof["latency_range"])
            rows.append(
                {
                    "tx_id": f"TX-{date_str.replace('-', '')}-{start_idx + i:04d}",
                    "timestamp": f"{date_str}T{hour:02d}:{minute:02d}:{second:02d}Z",
                    "channel": ch,
                    "amount_cop": amount,
                    "status": status,
                    "latency_ms": latency,
                    "customer_segment": rng.choice(segments),
                    "city": rng.choice(cities),
                }
            )
        return rows

    day1_rows = make_valid_rows("2026-04-10", 1, 60)
    # Add intentional malformed & duplicate records to demonstrate quarantine routing
    day1_malformed = [
        {
            "tx_id": "TX-20260410-BAD1",
            "timestamp": "2026-04-10T10:15:00Z",
            "channel": "APP",
            "amount_cop": -150000,
            "status": "APPROVED",
            "latency_ms": 140,
        },
        {
            "tx_id": "TX-20260410-BAD2",
            "timestamp": "2026-04-10T11:20:00Z",
            "channel": "BRANCH",
            "amount_cop": 320000,
            "status": "APPROVED",
            "latency_ms": 200,
        },
        {
            "tx_id": "TX-20260410-BAD3",
            "timestamp": "not-a-timestamp",
            "channel": "WEB",
            "amount_cop": 95000,
            "status": "FAILED",
            "latency_ms": 180,
        },
        {
            "tx_id": "",
            "timestamp": "2026-04-10T12:00:00Z",
            "channel": "POS",
            "amount_cop": 45000,
            "status": "APPROVED",
            "latency_ms": -10,
        },
        # Duplicate tx_id of the very first valid transaction
        dict(day1_rows[0]),
    ]
    day1_batch = day1_rows + day1_malformed

    day2_rows = make_valid_rows("2026-04-11", 101, 60)
    day2_malformed = [
        {
            "tx_id": "TX-20260411-BAD1",
            "timestamp": "2026-04-11T09:05:00Z",
            "channel": "ATM",
            "amount_cop": 0,
            "status": "APPROVED",
            "latency_ms": 250,
            "customer_segment": "RETAIL",
            "city": "CARTAGENA",
        }
    ]
    day2_batch = day2_rows + day2_malformed

    return day1_batch, day2_batch


def _to_csv_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Serialize a list of transaction dicts to UTF-8 CSV bytes."""
    fieldnames = [
        "tx_id",
        "timestamp",
        "channel",
        "amount_cop",
        "status",
        "latency_ms",
        "customer_segment",
        "city",
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _s3_event(bucket: str, key: str) -> dict[str, Any]:
    """Construct a realistic S3 ObjectCreated event payload for AWS Lambda."""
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


def _setup_mock_aws_resources() -> None:
    """Create mocked S3 buckets and DynamoDB table."""
    s3 = boto3.client("s3", region_name=AWS_REGION)
    s3.create_bucket(Bucket=RAW_BUCKET)
    s3.create_bucket(Bucket=CURATED_BUCKET)

    dynamodb = boto3.client("dynamodb", region_name=AWS_REGION)
    dynamodb.create_table(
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


@mock_aws
def run_demo(output_path: Path | None = None) -> dict[str, Any]:
    """Execute the full serverless ETL demo locally using moto."""
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
    os.environ["AWS_SECURITY_TOKEN"] = "testing"
    os.environ["AWS_SESSION_TOKEN"] = "testing"
    os.environ["AWS_DEFAULT_REGION"] = AWS_REGION
    os.environ["CURATED_BUCKET"] = CURATED_BUCKET
    os.environ["DDB_TABLE_NAME"] = DDB_TABLE

    _setup_mock_aws_resources()
    s3 = boto3.client("s3", region_name=AWS_REGION)

    day1_batch, day2_batch = _build_synthetic_batches(seed=42)
    key_day1 = "raw/banco_caribe_tx_20260410.json"
    key_day2 = "raw/banco_caribe_tx_20260411.csv"

    # 1. Upload raw batches to mocked S3
    s3.put_object(
        Bucket=RAW_BUCKET,
        Key=key_day1,
        Body=json.dumps(day1_batch).encode("utf-8"),
        ContentType="application/json",
    )
    s3.put_object(
        Bucket=RAW_BUCKET,
        Key=key_day2,
        Body=_to_csv_bytes(day2_batch),
        ContentType="text/csv",
    )

    # 2. Invoke ingest_transactions Lambda for both batches + 1 duplicate delivery
    res_day1 = ingest_handler(_s3_event(RAW_BUCKET, key_day1))
    res_day2 = ingest_handler(_s3_event(RAW_BUCKET, key_day2))
    res_dup = ingest_handler(_s3_event(RAW_BUCKET, key_day1))

    # 3. Inspect quarantine sample from S3
    quarantine_sample: list[dict[str, Any]] = []
    for q_key in res_day1["body"]["quarantine_keys"] + res_day2["body"]["quarantine_keys"]:
        q_body = s3.get_object(Bucket=CURATED_BUCKET, Key=q_key)["Body"].read().decode("utf-8")
        for line in q_body.strip().splitlines():
            quarantine_sample.append(json.loads(line))

    # 4. Invoke query_kpis Lambda (all channels + APP-only filter)
    all_kpis_resp = query_handler({"queryStringParameters": None})
    app_kpis_resp = query_handler({"queryStringParameters": {"channel": "APP"}})

    all_kpis_body = json.loads(all_kpis_resp["body"])
    app_kpis_body = json.loads(app_kpis_resp["body"])

    report: dict[str, Any] = {
        "bank": "Banco Caribe Digital (Synthetic Data)",
        "mode": "Local In-Memory AWS Emulation (moto @mock_aws)",
        "ingestion_runs": {
            "batch_2026_04_10_json": res_day1["body"],
            "batch_2026_04_11_csv": res_day2["body"],
            "duplicate_redelivery_check": res_dup["body"],
        },
        "totals": {
            "total_input_records": len(day1_batch) + len(day2_batch),
            "total_valid_records": res_day1["body"]["valid_records"] + res_day2["body"]["valid_records"],
            "total_quarantined_records": res_day1["body"]["quarantined_records"] + res_day2["body"]["quarantined_records"],
            "duplicate_events_skipped": res_dup["body"]["skipped_duplicate_files"],
        },
        "quarantine_reasons_sample": [
            {"tx_id": q["raw_record"].get("tx_id"), "errors": q["errors"]}
            for q in quarantine_sample
        ],
        "api_query_all_kpis": all_kpis_body,
        "api_query_app_only": app_kpis_body,
    }

    target_path = output_path or (PROJECT_ROOT / "reports" / "demo_output.json")
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return report


def _print_summary(report: dict[str, Any]) -> None:
    """Print a clean human-readable KPI summary table to stdout."""
    totals = report["totals"]
    print("=" * 78)
    print("  BANCO CARIBE DIGITAL — AWS SERVERLESS ETL DEMO (moto @mock_aws)")
    print("=" * 78)
    print(
        f"  Input: {totals['total_input_records']} | "
        f"Valid (Curated S3): {totals['total_valid_records']} | "
        f"Quarantined: {totals['total_quarantined_records']} | "
        f"Duplicate Events Skipped: {totals['duplicate_events_skipped']}"
    )
    print("-" * 78)
    print(f"  {'Date':<12} {'Channel':<8} {'Tx Count':>8} {'Failed':>8} {'Fail %':>8} {'Total COP':>18} {'Avg ms':>8}")
    print("-" * 78)
    for row in report["api_query_all_kpis"]["kpis"]:
        print(
            f"  {row['tx_date']:<12} {row['channel']:<8} "
            f"{row['tx_count']:>8} {row['failed_count']:>8} "
            f"{row['failure_rate_pct']:>7.2f}% "
            f"{row['total_amount_cop']:>18,.2f} {row['avg_latency_ms']:>8.2f}"
        )
    print("=" * 78)
    print("  Saved full report to: reports/demo_output.json")


if __name__ == "__main__":
    demo_report = run_demo()
    _print_summary(demo_report)
