"""SQS consumer (used for both the Standard and the FIFO queue).

Responsibilities
  1. Validate every order (malformed ones must never crash the consumer).
  2. Store the order in DynamoDB IDEMPOTENTLY (conditional put on orderId).
  3. Report partial batch failures so only the bad messages are retried;
     SQS then moves them to the DLQ after maxReceiveCount receives.
"""
import json
import logging
import os
import time
from collections import Counter
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

TABLE_NAME = os.environ["TABLE_NAME"]
QUEUE_KIND = os.environ.get("QUEUE_KIND", "standard")  # standard | fifo
TTL_SECONDS = int(os.environ.get("TTL_SECONDS", str(7 * 86400)))
# Lab-only switch that enables the "_simulate" field used by the demo scripts.
ALLOW_SIMULATION = os.environ.get("ALLOW_SIMULATION", "false").lower() == "true"

_table = None


def table():
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb").Table(TABLE_NAME)
    return _table


class InvalidOrder(Exception):
    """Permanent error: the message can never succeed -> retried, then DLQ."""


class TransientError(Exception):
    """Simulated temporary failure (demo of message-driven retry)."""


class CrashRequested(Exception):
    """Simulated unhandled crash (demo of the Lambda Errors alarm)."""


def _is_number(v):
    return isinstance(v, (int, Decimal)) and not isinstance(v, bool)


def validate_order(o):
    if not isinstance(o, dict):
        raise InvalidOrder("body is not a JSON object")
    oid = o.get("orderId")
    if not isinstance(oid, str) or not 1 <= len(oid) <= 128:
        raise InvalidOrder("orderId must be a string of 1..128 chars")
    cid = o.get("customerId")
    if not isinstance(cid, str) or not cid.strip():
        raise InvalidOrder("customerId must be a non-empty string")
    items = o.get("items")
    if not isinstance(items, list) or not 1 <= len(items) <= 100:
        raise InvalidOrder("items must be a list of 1..100 entries")
    for it in items:
        if not isinstance(it, dict):
            raise InvalidOrder("item is not an object")
        sku = it.get("sku")
        if not isinstance(sku, str) or not sku.strip():
            raise InvalidOrder("item.sku must be a non-empty string")
        qty = it.get("qty")
        if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0:
            raise InvalidOrder("item.qty must be a positive integer")
        price = it.get("price")
        if not _is_number(price) or price < 0:
            raise InvalidOrder("item.price must be a number >= 0")


def process_record(rec):
    """Returns 'processed' or 'duplicate'. Raises on failure."""
    try:
        order = json.loads(rec["body"], parse_float=Decimal)
    except (ValueError, TypeError) as e:
        raise InvalidOrder(f"body is not valid JSON: {e}")
    validate_order(order)

    receive_count = int(rec["attributes"].get("ApproximateReceiveCount", "1"))
    sim = order.pop("_simulate", None)
    if ALLOW_SIMULATION and isinstance(sim, dict):
        if sim.get("crash"):
            raise CrashRequested("crash requested by order")
        until = sim.get("failUntilReceive")
        if until is not None and receive_count < int(until):
            raise TransientError(f"simulated failure on receive #{receive_count}")

    now_ms = int(time.time() * 1000)
    sent_ms = int(rec["attributes"].get("SentTimestamp", now_ms))
    total = sum(Decimal(i["qty"]) * Decimal(i["price"]) for i in order["items"])
    item = {
        "orderId": order["orderId"],
        "customerId": order["customerId"],
        "items": order["items"],
        "total": total,
        "status": "PROCESSED",
        "queueKind": QUEUE_KIND,
        "runId": str(order.get("runId", "none")),
        "messageId": rec["messageId"],
        "sentTs": sent_ms,
        "processedTs": now_ms,
        "latencyMs": now_ms - sent_ms,
        "receiveCount": receive_count,
        "ttl": int(time.time()) + TTL_SECONDS,
    }
    try:
        # IDEMPOTENCY: a redelivered / duplicated message can never overwrite
        # or duplicate an existing record.
        table().put_item(Item=item, ConditionExpression="attribute_not_exists(orderId)")
        return "processed"
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return "duplicate"
        raise


def handler(event, context=None):
    failures, blocked_groups, stats = [], set(), Counter()
    for rec in event.get("Records", []):
        mid = rec["messageId"]
        group = rec.get("attributes", {}).get("MessageGroupId")
        # FIFO: after a failure, the rest of the same group must be retried too
        # (otherwise ordering inside the group would be broken).
        if QUEUE_KIND == "fifo" and group in blocked_groups:
            failures.append(mid)
            stats["skipped_group_blocked"] += 1
            continue
        try:
            stats[process_record(rec)] += 1
        except CrashRequested:
            raise RuntimeError("simulated crash requested by an order")
        except InvalidOrder as e:
            logger.warning(json.dumps({"event": "invalid_order", "messageId": mid, "reason": str(e)}))
            failures.append(mid)
            stats["invalid"] += 1
            if group:
                blocked_groups.add(group)
        except Exception as e:  # noqa: BLE001 - never let one record kill the batch
            logger.error(json.dumps({"event": "record_failed", "messageId": mid, "error": repr(e)}))
            failures.append(mid)
            stats["failed"] += 1
            if group:
                blocked_groups.add(group)
    logger.info(json.dumps({"event": "batch_summary", "queueKind": QUEUE_KIND,
                            "size": len(event.get("Records", [])), **stats}))
    return {"batchItemFailures": [{"itemIdentifier": m} for m in failures]}
