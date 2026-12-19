"""POST /orders?queue=standard|fifo  -> validates lightly and sends to SQS."""
import base64
import json
import os
import time
import uuid

import boto3
from botocore.exceptions import ClientError

sqs = boto3.client("sqs")


def _urls():
    return {"standard": os.environ["STANDARD_QUEUE_URL"], "fifo": os.environ["FIFO_QUEUE_URL"]}


def _resp(code, body):
    return {"statusCode": code, "headers": {"Content-Type": "application/json"}, "body": json.dumps(body)}


def handler(event, context=None):
    qs = event.get("queryStringParameters") or {}
    kind = (qs.get("queue") or "standard").lower()
    urls = _urls()
    if kind not in urls:
        return _resp(400, {"error": "queue must be 'standard' or 'fifo'"})

    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    try:
        order = json.loads(raw)
    except ValueError:
        return _resp(400, {"error": "body is not valid JSON"})
    # Edge validation = fail fast for API clients. The consumer validates AGAIN
    # (defence in depth) because other producers can write to the queue.
    if not isinstance(order, dict) or not order.get("customerId") \
            or not isinstance(order.get("items"), list) or not order["items"]:
        return _resp(400, {"error": "customerId and non-empty items[] are required"})

    order.setdefault("orderId", str(uuid.uuid4()))
    order["enqueuedAt"] = int(time.time() * 1000)
    params = {"QueueUrl": urls[kind], "MessageBody": json.dumps(order)}
    if kind == "fifo":
        params["MessageGroupId"] = str(order["customerId"])[:128]
        params["MessageDeduplicationId"] = str(order["orderId"])[:128]
    try:
        r = sqs.send_message(**params)
    except ClientError as e:
        return _resp(502, {"error": "could not enqueue", "detail": e.response["Error"]["Code"]})
    return _resp(202, {"orderId": order["orderId"], "messageId": r["MessageId"], "queue": kind})
