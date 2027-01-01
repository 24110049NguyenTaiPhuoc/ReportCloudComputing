#!/usr/bin/env python3
"""Analyse one load-test run: throughput, p50/p95/p99 latency, DLQ entries, estimated cost.

  python scripts/analyze.py --stack orders-app --run-id standard-1215-101500 --queue standard
Run it ~5-10 min after the test (CloudWatch metrics are delayed).
Prices are us-east-1 LIST prices (no free tier) and MUST be re-checked on the AWS pricing pages
before you quote them in the report. Cost is an ESTIMATE; real billing is in the Learner Lab budget view.
"""
import argparse
import json
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).parent))
from lab_common import queue_name, stack_outputs  # noqa: E402

PRICE = {  # USD, us-east-1 list prices - VERIFY before use
    "sqs_standard_per_million": 0.40, "sqs_fifo_per_million": 0.50,
    "lambda_req_per_million": 0.20, "lambda_gb_s_arm": 0.0000133334,
    "ddb_write_per_million": 0.625, "ddb_read_per_million": 0.125,
    "apigw_http_per_million": 1.00,
}


def percentile(sorted_vals, p):
    """Nearest-rank percentile."""
    if not sorted_vals:
        return None
    k = max(0, math.ceil(p / 100 * len(sorted_vals)) - 1)
    return sorted_vals[k]


def estimate_cost(kind, sent, received, deleted, empty_receives, batch, invocations, duration_ms_sum, memory_mb, ddb_writes, api_calls):
    per_m = PRICE["sqs_fifo_per_million"] if kind == "fifo" else PRICE["sqs_standard_per_million"]
    # SQS bills API requests: 1 per SendMessage, 1 per ReceiveMessage call (<=10 msgs), 1 per DeleteMessageBatch (<=10)
    sqs_requests = sent + math.ceil(received / max(1, min(batch, 10))) + empty_receives + math.ceil(deleted / 10)
    sqs = sqs_requests / 1e6 * per_m
    lam = invocations / 1e6 * PRICE["lambda_req_per_million"] + (memory_mb / 1024) * (duration_ms_sum / 1000) * PRICE["lambda_gb_s_arm"]
    ddb = ddb_writes / 1e6 * PRICE["ddb_write_per_million"]
    api = api_calls / 1e6 * PRICE["apigw_http_per_million"]
    return {"sqsRequests": sqs_requests, "sqsUsd": sqs, "lambdaUsd": lam, "dynamodbUsd": ddb, "apiGatewayUsd": api,
            "totalUsd": sqs + lam + ddb + api}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stack", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--queue", choices=["standard", "fifo"], required=True)
    ap.add_argument("--batch-size", type=int, default=10, help="configured batch size of this queue")
    ap.add_argument("--memory-mb", type=int, default=256)
    a = ap.parse_args()

    out = stack_outputs(a.stack)
    fifo = a.queue == "fifo"
    table = boto3.resource("dynamodb").Table(out["TableName"])
    items, kw = [], {"FilterExpression": "runId = :r", "ExpressionAttributeValues": {":r": a.run_id},
                     "ProjectionExpression": "orderId, sentTs, processedTs, latencyMs, receiveCount"}
    while True:
        r = table.scan(**kw)
        items += r["Items"]
        if "LastEvaluatedKey" not in r:
            break
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
    if not items:
        sys.exit("no items for this run-id (check --run-id, wait for processing)")

    lat = sorted(int(i["latencyMs"]) for i in items)
    first_sent = min(int(i["sentTs"]) for i in items)
    last_done = max(int(i["processedTs"]) for i in items)
    span = (last_done - first_sent) / 1000
    redelivered = sum(1 for i in items if int(i["receiveCount"]) > 1)

    sqs = boto3.client("sqs")
    durl = out["FifoDlqUrl" if fifo else "StandardDlqUrl"]
    dlq = int(sqs.get_queue_attributes(QueueUrl=durl, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"])

    lt = Path(f"results/loadtest-{a.run_id}.json")
    lt_data = json.loads(lt.read_text()) if lt.exists() else {}
    start = datetime.fromtimestamp(first_sent / 1000 - 120, timezone.utc)
    end = datetime.fromtimestamp(last_done / 1000 + 300, timezone.utc)
    cw = boto3.client("cloudwatch")

    def metric(ns, name, dim, value, stat="Sum"):
        pts = cw.get_metric_statistics(Namespace=ns, MetricName=name, Dimensions=[{"Name": dim, "Value": value}],
                                       StartTime=start, EndTime=end, Period=60, Statistics=[stat])["Datapoints"]
        vals = [p[stat] for p in pts]
        return (max(vals) if stat == "Maximum" else sum(vals)) if vals else 0

    qn = queue_name(out["FifoQueueUrl" if fifo else "StandardQueueUrl"])
    fn = out["FifoProcessorName" if fifo else "StandardProcessorName"]
    sent, recv, dele, empty = (metric("AWS/SQS", m, "QueueName", qn) for m in
                               ("NumberOfMessagesSent", "NumberOfMessagesReceived", "NumberOfMessagesDeleted", "NumberOfEmptyReceives"))
    inv, dur_sum = metric("AWS/Lambda", "Invocations", "FunctionName", fn), metric("AWS/Lambda", "Duration", "FunctionName", fn)
    errs, thr = metric("AWS/Lambda", "Errors", "FunctionName", fn), metric("AWS/Lambda", "Throttles", "FunctionName", fn)
    conc = metric("AWS/Lambda", "ConcurrentExecutions", "FunctionName", fn, "Maximum")
    cost = estimate_cost(a.queue, sent or len(items), recv, dele, empty, a.batch_size, inv, dur_sum, a.memory_mb,
                         len(items), lt_data.get("accepted", len(items)))

    res = {"runId": a.run_id, "queue": a.queue, "processedOrders": len(items),
           "loadtest": lt_data or "loadtest json not found",
           "throughputOrdersPerSec_overall": round(len(items) / span, 3) if span else None,
           "processingWindowSec": round(span, 1),
           "latencyMs": {"p50": percentile(lat, 50), "p95": percentile(lat, 95), "p99": percentile(lat, 99),
                         "max": lat[-1], "avg": round(sum(lat) / len(lat), 1)},
           "redeliveredOrders": redelivered, "dlqVisibleNow": dlq,
           "lambda": {"invocations": inv, "avgBatchSize": round(recv / inv, 2) if inv else None, "errors": errs,
                      "throttles": thr, "maxConcurrent": conc, "avgDurationMs": round(dur_sum / inv, 1) if inv else None},
           "sqs": {"sent": sent, "received": recv, "deleted": dele, "emptyReceives": empty},
           "costEstimateUsd": {k: round(v, 6) if isinstance(v, float) else v for k, v in cost.items()},
           "priceAssumptions": PRICE}
    Path("results").mkdir(exist_ok=True)
    Path(f"results/analysis-{a.run_id}.json").write_text(json.dumps(res, indent=2, default=str))
    L = res["latencyMs"]
    md = (f"| Metric | {a.queue} |\n|---|---|\n| Orders processed | {len(items)} |\n"
          f"| Throughput (orders/s over {res['processingWindowSec']}s) | {res['throughputOrdersPerSec_overall']} |\n"
          f"| Latency p50 / p95 / p99 (ms) | {L['p50']} / {L['p95']} / {L['p99']} |\n"
          f"| DLQ entries | {dlq} |\n| Lambda errors / throttles | {errs} / {thr} |\n"
          f"| Max concurrent executions | {conc} |\n| Avg batch size | {res['lambda']['avgBatchSize']} |\n"
          f"| Est. cost (USD) | {res['costEstimateUsd']['totalUsd']} |\n")
    Path(f"results/analysis-{a.run_id}.md").write_text(md)
    print(md)
    print(f"saved results/analysis-{a.run_id}.json / .md")


if __name__ == "__main__":
    main()
