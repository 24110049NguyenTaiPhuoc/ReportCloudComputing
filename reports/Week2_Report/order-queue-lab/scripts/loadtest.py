#!/usr/bin/env python3
"""Paced load generator: N orders spread evenly over D seconds through the API.

  python scripts/loadtest.py --stack orders-app --queue standard --orders 500 --duration 600
  python scripts/loadtest.py --stack orders-app --queue fifo     --orders 20 --duration 20 --malformed 14   # smoke test

Pacing note: ~0.83 req/s keeps the producer Lambda at 1-2 concurrent executions,
leaving the rest of the 10-execution Learner Lab limit to the processors.
"""
import argparse
import json
import random
import statistics
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).parent))
from lab_common import malformed_payloads, send_raw, stack_outputs  # noqa: E402


def post(url, body, retries=3):
    data = json.dumps(body).encode()
    for attempt in range(retries + 1):
        t = time.time()
        try:
            req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=15) as r:
                return r.status, (time.time() - t) * 1000
        except urllib.error.HTTPError as e:
            status = e.code
        except Exception:  # noqa: BLE001
            status = 0
        if attempt < retries and (status == 429 or status >= 500 or status == 0):
            time.sleep(0.5 * 2 ** attempt)
            continue
        return status, (time.time() - t) * 1000


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stack", required=True)
    ap.add_argument("--queue", choices=["standard", "fifo"], default="standard")
    ap.add_argument("--orders", type=int, default=500)
    ap.add_argument("--duration", type=int, default=600, help="seconds over which orders are spread")
    ap.add_argument("--customers", type=int, default=50, help="distinct customerIds (= FIFO message groups)")
    ap.add_argument("--malformed", type=int, default=0, help="inject N malformed messages directly into the queue")
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()

    out = stack_outputs(a.stack)
    api = f"{out['ApiUrl']}?queue={a.queue}"
    run_id = a.run_id or f"{a.queue}-{time.strftime('%m%d-%H%M%S')}"
    interval = a.duration / a.orders
    print(f"run-id={run_id} api={api} orders={a.orders} over {a.duration}s (1 every {interval:.2f}s)")

    if a.malformed:
        sqs = boto3.client("sqs")
        url = out["StandardQueueUrl" if a.queue == "standard" else "FifoQueueUrl"]
        for i, (label, body) in enumerate(malformed_payloads(run_id)[: a.malformed]):
            send_raw(sqs, url, body, a.queue == "fifo", group=f"malformed-{i}")
        print(f"injected {min(a.malformed, 14)} malformed messages")

    t0 = time.time()
    results = []

    def one(i):
        delay = t0 + i * interval - time.time()
        if delay > 0:
            time.sleep(delay)
        order = {"orderId": f"{run_id}-{i:05d}", "customerId": f"cust-{random.randrange(a.customers)}", "runId": run_id,
                 "items": [{"sku": f"SKU-{random.randrange(100)}", "qty": random.randint(1, 5),
                            "price": round(random.uniform(1, 100), 2)} for _ in range(random.randint(1, 4))]}
        status, ms = post(api, order)
        results.append({"i": i, "status": status, "ms": ms, "t": time.time()})

    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        list(ex.map(one, range(a.orders)))
    end = time.time()

    ok = [r for r in results if r["status"] == 202]
    lat = sorted(r["ms"] for r in ok)
    summary = {"runId": run_id, "queue": a.queue, "orders": a.orders, "accepted": len(ok),
               "failed": a.orders - len(ok), "startTs": int(t0 * 1000), "endTs": int(end * 1000),
               "elapsedSec": round(end - t0, 1), "sendRatePerSec": round(len(ok) / (end - t0), 3),
               "apiLatencyMs": {"p50": round(statistics.median(lat), 1) if lat else None,
                                "p95": round(lat[int(0.95 * len(lat)) - 1], 1) if lat else None},
               "malformedInjected": min(a.malformed, 14)}
    Path("results").mkdir(exist_ok=True)
    Path(f"results/loadtest-{run_id}.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))
    print(f"next: python scripts/analyze.py --stack {a.stack} --run-id {run_id} --queue {a.queue}  (wait ~5 min for CloudWatch)")


if __name__ == "__main__":
    main()
