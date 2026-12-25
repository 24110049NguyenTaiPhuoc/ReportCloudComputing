#!/usr/bin/env python3
"""Trigger each CloudWatch alarm for real, to capture evidence screenshots.

  python scripts/trigger_alarms.py --stack orders-app dlq        # DLQ alarm      (~3-4 min)
  python scripts/trigger_alarms.py --stack orders-app errors     # Lambda Errors  (~2-3 min)
  python scripts/trigger_alarms.py --stack orders-app age        # pauses consumer, sends msgs; wait > 6 min, then:
  python scripts/trigger_alarms.py --stack orders-app age-resume # re-enables consumer (ALWAYS run this!)
"""
import argparse
import json
import sys
import time
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).parent))
from lab_common import malformed_payloads, send_raw, stack_outputs  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--stack", required=True)
ap.add_argument("what", choices=["dlq", "errors", "age", "age-resume"])
ap.add_argument("--queue", choices=["standard", "fifo"], default="standard")
a = ap.parse_args()
out = stack_outputs(a.stack)
fifo = a.queue == "fifo"
qurl = out["FifoQueueUrl" if fifo else "StandardQueueUrl"]
sqs, lam = boto3.client("sqs"), boto3.client("lambda")
fn = out["FifoProcessorName" if fifo else "StandardProcessorName"]


def set_mapping(enabled):
    for m in lam.list_event_source_mappings(FunctionName=fn)["EventSourceMappings"]:
        lam.update_event_source_mapping(UUID=m["UUID"], Enabled=enabled)
        print(("enabled" if enabled else "disabled"), m["UUID"])


if a.what == "dlq":
    label, body = malformed_payloads("alarm-dlq")[0]
    send_raw(sqs, qurl, body, fifo, group="alarm-dlq")
    print("sent 1 malformed message -> it reaches the DLQ after maxReceiveCount receives; DLQ alarm fires within ~1-2 min after that")
elif a.what == "errors":
    o = {"orderId": f"alarm-crash-{int(time.time())}", "customerId": "c", "runId": "alarm",
         "items": [{"sku": "S", "qty": 1, "price": 1}], "_simulate": {"crash": True}}
    send_raw(sqs, qurl, json.dumps(o), fifo, group="alarm-crash")
    print("sent a 'crash' order -> unhandled exception on every receive => Lambda Errors > 0 (needs AllowSimulation=true)")
elif a.what == "age":
    set_mapping(False)
    for i in range(3):
        o = {"orderId": f"alarm-age-{int(time.time())}-{i}", "customerId": f"age-{i}", "runId": "alarm-age",
             "items": [{"sku": "S", "qty": 1, "price": 1}]}
        send_raw(sqs, qurl, json.dumps(o), fifo, group=f"age-{i}")
    print("consumer PAUSED, 3 messages waiting. Wait > 6 min for ApproximateAgeOfOldestMessage > 300 s, screenshot the alarm, then run: age-resume")
else:
    set_mapping(True)
