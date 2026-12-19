#!/usr/bin/env python3
"""Demo: message-driven retry with maxReceiveCount.
 - order A fails on receives 1..2, succeeds on receive 3  -> stored with receiveCount=3
 - order B always fails                                   -> moved to the DLQ after maxReceiveCount
Needs AllowSimulation=true (default in the lab). ~3-4 min.
"""
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).parent))
from lab_common import send_raw, stack_outputs  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--stack", required=True)
ap.add_argument("--queue", choices=["standard", "fifo"], default="standard")
a = ap.parse_args()
out = stack_outputs(a.stack)
fifo = a.queue == "fifo"
sqs, table = boto3.client("sqs"), boto3.resource("dynamodb").Table(out["TableName"])
qurl = out["FifoQueueUrl" if fifo else "StandardQueueUrl"]
durl = out["FifoDlqUrl" if fifo else "StandardDlqUrl"]
t = int(time.time())
base = {"customerId": "retry-cust", "runId": "retry", "items": [{"sku": "S", "qty": 1, "price": 1}]}
A, B = f"retry-ok-{t}", f"retry-dead-{t}"
send_raw(sqs, qurl, json.dumps({**base, "orderId": A, "_simulate": {"failUntilReceive": 3}}), fifo, group="retry-A")
send_raw(sqs, qurl, json.dumps({**base, "orderId": B, "_simulate": {"failUntilReceive": 99}}), fifo, group="retry-B")
print("sent A (recovers on 3rd receive) and B (never recovers); waiting for visibility timeouts...")
for _ in range(24):
    time.sleep(15)
    ia = table.get_item(Key={"orderId": A}).get("Item")
    dl = int(sqs.get_queue_attributes(QueueUrl=durl, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"])
    print(f"  A stored={bool(ia)} receiveCount={ia['receiveCount'] if ia else '-'}   DLQ size={dl}")
    if ia and dl:
        break
print("B stored (should be False):", "Item" in table.get_item(Key={"orderId": B}))
