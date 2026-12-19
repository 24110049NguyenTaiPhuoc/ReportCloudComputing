#!/usr/bin/env python3
"""Demo: the same order delivered 3 times -> exactly one DynamoDB record.

  python scripts/demo_idempotency.py --stack orders-app --queue standard
"""
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).parent))
from lab_common import stack_outputs  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--stack", required=True)
ap.add_argument("--queue", choices=["standard", "fifo"], default="standard")
a = ap.parse_args()
out = stack_outputs(a.stack)
fifo = a.queue == "fifo"
qurl = out["FifoQueueUrl" if fifo else "StandardQueueUrl"]
sqs, table = boto3.client("sqs"), boto3.resource("dynamodb").Table(out["TableName"])
oid = f"idem-{a.queue}-{int(time.time())}"
body = json.dumps({"orderId": oid, "customerId": "idem-cust", "runId": "idem",
                   "items": [{"sku": "SKU-9", "qty": 2, "price": 5}]})
for n in range(3):                       # 3 distinct SQS messages carrying the SAME order (worst case: producer retry)
    kw = {"QueueUrl": qurl, "MessageBody": body}
    if fifo:
        kw.update(MessageGroupId="idem-cust", MessageDeduplicationId=uuid.uuid4().hex)  # bypass SQS-level dedup on purpose
    sqs.send_message(**kw)
print(f"sent order {oid} 3 times"); time.sleep(15)
items = [i for i in table.scan(FilterExpression="orderId = :o", ExpressionAttributeValues={":o": oid})["Items"]]
print(f"DynamoDB records for {oid}: {len(items)}  (expected 1)")
print(json.dumps({k: str(v) for k, v in items[0].items() if k in ("orderId", "messageId", "receiveCount", "status")}) if items else "not processed yet - wait and rerun")
logs = boto3.client("logs")
fn = out["FifoProcessorName" if fifo else "StandardProcessorName"]
ev = logs.filter_log_events(logGroupName=f"/aws/lambda/{fn}", startTime=int((time.time() - 120) * 1000), filterPattern='"duplicate"')
print("log lines mentioning duplicate (batch_summary):", len(ev["events"]))
