"""AWS Lambda API Gateway handler for querying daily banking channel KPIs.

Supports:
- ``GET /kpis`` — returns KPIs across all channels (``APP``, ``WEB``, ``ATM``, ``POS``).
- ``GET /kpis?channel=APP`` — returns daily KPIs for a specific channel.
- ``GET /kpis?channel=APP&date=2026-04-10`` — returns KPIs for a specific channel and date.
"""

from __future__ import annotations

import json
import os
import re
from decimal import Decimal
from typing import Any

import boto3
from boto3.dynamodb.conditions import Key

VALID_CHANNELS = ("APP", "WEB", "ATM", "POS")
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _decimal_to_native(obj: Any) -> Any:
    """Convert DynamoDB Decimal values into JSON-serializable int/float types."""
    if isinstance(obj, Decimal):
        return int(obj) if obj == obj.to_integral_value() else float(obj)
    if isinstance(obj, list):
        return [_decimal_to_native(item) for item in obj]
    if isinstance(obj, dict):
        return {k: _decimal_to_native(v) for k, v in obj.items()}
    return obj


def _response(status_code: int, payload: dict[str, Any]) -> dict[str, Any]:
    """Build a standard AWS API Gateway Proxy Integration response."""
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(_decimal_to_native(payload), ensure_ascii=False),
    }


def lambda_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Handle API Gateway GET /kpis requests against DynamoDB."""
    table_name = os.environ.get("DDB_TABLE_NAME", "banking_channel_kpis")
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION", "us-east-1")

    params = event.get("queryStringParameters") or {}
    raw_channel = params.get("channel")
    tx_date = params.get("date")

    channels_to_query: list[str]
    if raw_channel is not None and str(raw_channel).strip() != "":
        channel = str(raw_channel).strip().upper()
        if channel not in VALID_CHANNELS:
            return _response(
                400,
                {
                    "error": f"Invalid channel '{raw_channel}'.",
                    "allowed_channels": list(VALID_CHANNELS),
                },
            )
        channels_to_query = [channel]
    else:
        channels_to_query = list(VALID_CHANNELS)

    if tx_date is not None and str(tx_date).strip() != "":
        tx_date = str(tx_date).strip()
        if not DATE_PATTERN.match(tx_date):
            return _response(
                400,
                {
                    "error": f"Invalid date '{tx_date}'. Expected format YYYY-MM-DD.",
                },
            )
    else:
        tx_date = None

    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(table_name)

    items: list[dict[str, Any]] = []
    for ch in channels_to_query:
        key_expr = Key("channel").eq(ch)
        if tx_date:
            key_expr = key_expr & Key("tx_date").eq(tx_date)

        result = table.query(KeyConditionExpression=key_expr)
        for item in result.get("Items", []):
            tx_count = int(item.get("tx_count", 0))
            failed_count = int(item.get("failed_count", 0))
            failure_rate = round((failed_count / tx_count) * 100, 2) if tx_count > 0 else 0.0
            items.append(
                {
                    "channel": item["channel"],
                    "tx_date": item["tx_date"],
                    "tx_count": tx_count,
                    "failed_count": failed_count,
                    "failure_rate_pct": failure_rate,
                    "total_amount_cop": float(item.get("total_amount_cop", Decimal("0"))),
                    "avg_latency_ms": float(item.get("avg_latency_ms", Decimal("0"))),
                    "updated_at": item.get("updated_at"),
                }
            )

    items.sort(key=lambda row: (row["tx_date"], row["channel"]))
    return _response(
        200,
        {
            "count": len(items),
            "filters": {
                "channel": channels_to_query[0] if len(channels_to_query) == 1 else "ALL",
                "date": tx_date or "ALL",
            },
            "kpis": items,
        },
    )
