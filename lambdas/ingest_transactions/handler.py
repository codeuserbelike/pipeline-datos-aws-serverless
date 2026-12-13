"""AWS Lambda handler for ingesting and validating raw banking transaction batches.

Triggered by Amazon S3 ``ObjectCreated`` events on the raw landing bucket.
Valid records are partitioned by date (Hive-style ``year=YYYY/month=MM/day=DD``)
into the curated S3 bucket, invalid or duplicate records are routed to a
quarantine prefix with detailed error reasons, and per-channel daily KPIs are
atomically aggregated in Amazon DynamoDB using Decimal precision.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote_plus

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

VALID_CHANNELS = frozenset({"APP", "WEB", "ATM", "POS"})
VALID_STATUSES = frozenset({"APPROVED", "FAILED", "REVERSED"})
REQUIRED_FIELDS = ("tx_id", "timestamp", "channel", "amount_cop", "status", "latency_ms")


def _get_config() -> tuple[str, str, str]:
    """Read runtime configuration from Lambda environment variables."""
    curated_bucket = os.environ.get("CURATED_BUCKET", "banco-caribe-curated")
    table_name = os.environ.get("DDB_TABLE_NAME", "banking_channel_kpis")
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    return curated_bucket, table_name, region


def _parse_raw_payload(key: str, raw_bytes: bytes) -> list[dict[str, Any]]:
    """Parse a raw S3 batch file in JSON, JSONL, or CSV format."""
    text = raw_bytes.decode("utf-8-sig").strip()
    if not text:
        return []

    lower_key = key.lower()
    if lower_key.endswith(".csv"):
        reader = csv.DictReader(io.StringIO(text))
        return [dict(row) for row in reader]

    if lower_key.endswith(".jsonl") or lower_key.endswith(".ndjson"):
        records: list[dict[str, Any]] = []
        for idx, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped)
                records.append(parsed if isinstance(parsed, dict) else {"_raw_line": stripped, "_parse_error": f"line {idx} is not a JSON object"})
            except json.JSONDecodeError as exc:
                records.append({"_raw_line": stripped, "_parse_error": f"invalid JSON on line {idx}: {exc.msg}"})
        return records

    # Default: JSON array or single JSON object
    parsed_json = json.loads(text)
    if isinstance(parsed_json, list):
        return [item if isinstance(item, dict) else {"_raw_item": item, "_parse_error": "item is not a JSON object"} for item in parsed_json]
    if isinstance(parsed_json, dict):
        return [parsed_json]
    raise ValueError("Unsupported JSON root type; expected array or object.")


def validate_record(record: dict[str, Any], seen_tx_ids: set[str]) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate and normalize a single banking transaction record.

    Returns a tuple ``(clean_record, errors)``. When ``errors`` is non-empty,
    ``clean_record`` is ``None`` and the record should be sent to quarantine.
    """
    errors: list[str] = []

    if "_parse_error" in record:
        return None, [str(record["_parse_error"])]

    # Check required fields presence
    for field in REQUIRED_FIELDS:
        value = record.get(field)
        if value is None or (isinstance(value, str) and not value.strip()):
            errors.append(f"missing required field: {field}")

    # Validate tx_id and deduplicate within batch
    tx_id_raw = record.get("tx_id")
    tx_id = str(tx_id_raw).strip() if tx_id_raw is not None else ""
    if tx_id and tx_id in seen_tx_ids:
        errors.append(f"duplicate tx_id in batch: {tx_id}")

    # Validate timestamp (ISO-8601)
    tx_date = ""
    timestamp_iso = ""
    ts_raw = record.get("timestamp")
    if ts_raw is not None and str(ts_raw).strip():
        try:
            normalized_ts = str(ts_raw).strip().replace("Z", "+00:00")
            dt = datetime.fromisoformat(normalized_ts)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            tx_date = dt.strftime("%Y-%m-%d")
            timestamp_iso = dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        except ValueError:
            errors.append(f"invalid ISO-8601 timestamp: {ts_raw}")

    # Validate channel
    channel_raw = record.get("channel")
    channel = str(channel_raw).strip().upper() if channel_raw is not None else ""
    if channel and channel not in VALID_CHANNELS:
        errors.append(f"invalid channel '{channel}'; expected one of {sorted(VALID_CHANNELS)}")

    # Validate status
    status_raw = record.get("status")
    status = str(status_raw).strip().upper() if status_raw is not None else ""
    if status and status not in VALID_STATUSES:
        errors.append(f"invalid status '{status}'; expected one of {sorted(VALID_STATUSES)}")

    # Validate positive amount_cop using Decimal for financial accuracy
    amount_dec: Decimal | None = None
    amount_raw = record.get("amount_cop")
    if amount_raw is not None and str(amount_raw).strip() != "":
        try:
            amount_dec = Decimal(str(amount_raw).strip())
            if amount_dec.is_nan() or amount_dec.is_infinite():
                errors.append(f"non-finite amount_cop: {amount_raw}")
                amount_dec = None
            elif amount_dec <= Decimal("0"):
                errors.append(f"amount_cop must be positive, got {amount_dec}")
        except InvalidOperation:
            errors.append(f"invalid numeric amount_cop: {amount_raw}")

    # Validate non-negative latency_ms
    latency_dec: Decimal | None = None
    latency_raw = record.get("latency_ms")
    if latency_raw is not None and str(latency_raw).strip() != "":
        try:
            latency_dec = Decimal(str(latency_raw).strip())
            if latency_dec.is_nan() or latency_dec.is_infinite():
                errors.append(f"non-finite latency_ms: {latency_raw}")
                latency_dec = None
            elif latency_dec < Decimal("0"):
                errors.append(f"latency_ms must be non-negative, got {latency_dec}")
        except InvalidOperation:
            errors.append(f"invalid numeric latency_ms: {latency_raw}")

    if errors:
        return None, errors

    seen_tx_ids.add(tx_id)
    assert amount_dec is not None and latency_dec is not None

    clean_record: dict[str, Any] = {
        "tx_id": tx_id,
        "timestamp": timestamp_iso,
        "tx_date": tx_date,
        "channel": channel,
        "amount_cop": float(amount_dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
        "amount_cop_dec": amount_dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
        "status": status,
        "latency_ms": int(latency_dec.quantize(Decimal("1"), rounding=ROUND_HALF_UP)),
        "latency_ms_dec": latency_dec,
        "customer_segment": str(record.get("customer_segment", "RETAIL")).strip().upper() or "RETAIL",
        "city": str(record.get("city", "CARTAGENA")).strip().upper() or "CARTAGENA",
    }
    return clean_record, []


def _is_batch_already_processed(s3_client: Any, curated_bucket: str, marker_key: str) -> bool:
    """Check S3 idempotency marker to guard against duplicate S3 event delivery."""
    try:
        s3_client.head_object(Bucket=curated_bucket, Key=marker_key)
        return True
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "")
        if error_code in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def _update_channel_kpi(
    table: Any,
    channel: str,
    tx_date: str,
    tx_count: int,
    failed_count: int,
    total_amount_cop: Decimal,
    total_latency_ms: Decimal,
    updated_at: str,
) -> dict[str, Any]:
    """Atomically increment daily channel KPIs in DynamoDB and recompute exact avg_latency_ms."""
    response = table.update_item(
        Key={"channel": channel, "tx_date": tx_date},
        UpdateExpression=(
            "ADD tx_count :tc, failed_count :fc, total_amount_cop :amt, total_latency_ms :lat "
            "SET updated_at = :ts"
        ),
        ExpressionAttributeValues={
            ":tc": Decimal(tx_count),
            ":fc": Decimal(failed_count),
            ":amt": total_amount_cop.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
            ":lat": total_latency_ms.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
            ":ts": updated_at,
        },
        ReturnValues="ALL_NEW",
    )
    attrs = response["Attributes"]
    new_tx_count = attrs["tx_count"]
    new_total_latency = attrs["total_latency_ms"]
    avg_latency = (new_total_latency / new_tx_count).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    table.update_item(
        Key={"channel": channel, "tx_date": tx_date},
        UpdateExpression="SET avg_latency_ms = :avg",
        ExpressionAttributeValues={":avg": avg_latency},
    )
    attrs["avg_latency_ms"] = avg_latency
    return attrs


def lambda_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """AWS Lambda entry point triggered by S3 ObjectCreated events."""
    curated_bucket, table_name, region = _get_config()
    s3_client = boto3.client("s3", region_name=region)
    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(table_name)

    ingested_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    summary: dict[str, Any] = {
        "processed_files": 0,
        "skipped_duplicate_files": 0,
        "valid_records": 0,
        "quarantined_records": 0,
        "curated_keys": [],
        "quarantine_keys": [],
        "kpi_partitions_updated": 0,
    }

    for record_event in event.get("Records", []):
        source_bucket = record_event["s3"]["bucket"]["name"]
        source_key = unquote_plus(record_event["s3"]["object"]["key"])
        marker_key = f"curated/_processed/{quote(source_key, safe='')}.done"

        if _is_batch_already_processed(s3_client, curated_bucket, marker_key):
            logger.info("Skipping already processed batch: s3://%s/%s", source_bucket, source_key)
            summary["skipped_duplicate_files"] += 1
            continue

        obj = s3_client.get_object(Bucket=source_bucket, Key=source_key)
        raw_bytes = obj["Body"].read()
        raw_records = _parse_raw_payload(source_key, raw_bytes)

        seen_tx_ids: set[str] = set()
        valid_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
        quarantined: list[dict[str, Any]] = []
        kpi_aggregates: dict[tuple[str, str], dict[str, Any]] = defaultdict(
            lambda: {
                "tx_count": 0,
                "failed_count": 0,
                "total_amount_cop": Decimal("0.00"),
                "total_latency_ms": Decimal("0.00"),
            }
        )

        for raw_rec in raw_records:
            clean_rec, errors = validate_record(raw_rec, seen_tx_ids)
            if errors or clean_rec is None:
                quarantined.append(
                    {
                        "source_bucket": source_bucket,
                        "source_key": source_key,
                        "ingested_at": ingested_at,
                        "errors": errors,
                        "raw_record": raw_rec,
                    }
                )
                continue

            tx_date = clean_rec["tx_date"]
            channel = clean_rec["channel"]
            agg = kpi_aggregates[(channel, tx_date)]
            agg["tx_count"] += 1
            if clean_rec["status"] == "FAILED":
                agg["failed_count"] += 1
            agg["total_amount_cop"] += clean_rec["amount_cop_dec"]
            agg["total_latency_ms"] += clean_rec["latency_ms_dec"]

            # Remove internal Decimal helper keys before serializing to curated JSONL
            curated_row = {k: v for k, v in clean_rec.items() if not k.endswith("_dec")}
            valid_by_date[tx_date].append(curated_row)

        stem = Path(source_key).stem

        # Write curated Hive-partitioned JSONL files
        for tx_date, rows in sorted(valid_by_date.items()):
            year, month, day = tx_date.split("-")
            curated_key = f"curated/year={year}/month={month}/day={day}/{stem}.jsonl"
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
            s3_client.put_object(
                Bucket=curated_bucket,
                Key=curated_key,
                Body=body.encode("utf-8"),
                ContentType="application/x-ndjson",
            )
            summary["curated_keys"].append(curated_key)
            summary["valid_records"] += len(rows)

        # Write quarantine dead-letter file when invalid/duplicate rows exist
        if quarantined:
            quarantine_key = f"quarantine/{stem}_quarantine.jsonl"
            q_body = "\n".join(json.dumps(q, ensure_ascii=False) for q in quarantined) + "\n"
            s3_client.put_object(
                Bucket=curated_bucket,
                Key=quarantine_key,
                Body=q_body.encode("utf-8"),
                ContentType="application/x-ndjson",
            )
            summary["quarantine_keys"].append(quarantine_key)
            summary["quarantined_records"] += len(quarantined)

        # Persist daily channel KPIs in DynamoDB
        for (channel, tx_date), agg in sorted(kpi_aggregates.items()):
            _update_channel_kpi(
                table=table,
                channel=channel,
                tx_date=tx_date,
                tx_count=agg["tx_count"],
                failed_count=agg["failed_count"],
                total_amount_cop=agg["total_amount_cop"],
                total_latency_ms=agg["total_latency_ms"],
                updated_at=ingested_at,
            )
            summary["kpi_partitions_updated"] += 1

        # Write idempotency marker after successful processing
        s3_client.put_object(
            Bucket=curated_bucket,
            Key=marker_key,
            Body=json.dumps({"source_key": source_key, "processed_at": ingested_at}).encode("utf-8"),
            ContentType="application/json",
        )
        summary["processed_files"] += 1

    logger.info("Ingestion complete: %s", json.dumps(summary))
    return {"statusCode": 200, "body": summary}
