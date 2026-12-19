#!/usr/bin/env python3
"""Demo: >=10 malformed orders -> DLQ, consumer never crashes, valid orders still processed.

  python scripts/demo_malformed.py --stack orders-app --queue standard
Takes about (maxReceiveCount x visibilityTimeout) = ~3-4 min with the defaults.
"""
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).parent))
from lab_common import malformed_payloads, send_raw, stack_outputs  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--stack", required=True)
ap.add_argument("--queue", choices=["standard", "fifo"], default="standard")
ap.add_argument("--valid", type=int, default=10, help="valid orders mixed in")
ap.add_argument("--timeout", type=int, default=420)
a = ap.parse_args()

out = stack_outputs(a.stack)
fifo = a.queue == "fifo"
qurl = out["FifoQueueUrl" if fifo else "StandardQueueUrl"]
durl = out["FifoDlqUrl" if fifo else "StandardDlqUrl"]
sqs, ddb, cw = boto3.client("sqs"), boto3.resource("dynamodb"), boto3.client("cloudwatch")
table = ddb.Table(out["TableName"])
run_id = f"malformed-{a.queue}-{int(time.time())}"


def dlq_count():
    at = sqs.get_queue_attributes(QueueUrl=durl, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]
    return int(at["ApproximateNumberOfMessages"])


before = dlq_count()
bad = malformed_payloads(run_id)
for i, (label, body) in enumerate(bad):
    send_raw(sqs, qurl, body, fifo, group=f"bad-{i}")           # each in its own FIFO group
for i in range(a.valid):
    o = {"orderId": f"{run_id}-ok{i}", "customerId": f"good-{i}", "runId": run_id,
         "items": [{"sku": "SKU-1", "qty": 1, "price": 10}]}
    send_raw(sqs, qurl, json.dumps(o), fifo, group=f"good-{i}")
print(f"sent {len(bad)} malformed + {a.valid} valid orders to {a.queue} (DLQ before: {before})")

t0 = time.time()
while time.time() - t0 < a.timeout:
    d = dlq_count() - before
    print(f"  +{int(time.time() - t0):>3}s  DLQ +{d}/{len(bad)}")
    if d >= len(bad):
        break
    time.sleep(20)

stored = sum(1 for i in range(a.valid) if "Item" in table.get_item(Key={"orderId": f"{run_id}-ok{i}"}))
print(f"\nvalid orders stored in DynamoDB: {stored}/{a.valid}")
print(f"malformed orders in DLQ        : {dlq_count() - before}/{len(bad)}")
fn = out["FifoProcessorName" if fifo else "StandardProcessorName"]
end = time.time()
err = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Errors", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                               StartTime=t0 - 60, EndTime=end + 60, Period=60, Statistics=["Sum"])
print(f"Lambda Errors metric during test: {sum(p['Sum'] for p in err['Datapoints'])} (expected 0: failures are reported per item, not by crashing)")
print("\nSample DLQ message:")
m = sqs.receive_message(QueueUrl=durl, MaxNumberOfMessages=1, VisibilityTimeout=0)
print(m["Messages"][0]["Body"][:200] if m.get("Messages") else "(none visible yet)")
Path("results").mkdir(exist_ok=True)
Path(f"results/{run_id}.json").write_text(json.dumps({"malformedSent": len(bad), "inDlq": dlq_count() - before,
                                                      "validSent": a.valid, "validStored": stored}, indent=2))
