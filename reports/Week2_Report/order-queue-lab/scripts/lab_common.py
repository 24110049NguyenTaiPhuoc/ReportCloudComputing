"""Helpers shared by the lab scripts."""
import json
import uuid

import boto3


def stack_outputs(stack, region=None):
    cf = boto3.client("cloudformation", region_name=region)
    outs = cf.describe_stacks(StackName=stack)["Stacks"][0].get("Outputs", [])
    return {o["OutputKey"]: o["OutputValue"] for o in outs}


def queue_name(url):
    return url.rstrip("/").split("/")[-1]


def send_raw(sqs, url, body, fifo, group=None):
    """Send straight to SQS (bypasses the API) - used to inject malformed orders."""
    kw = {"QueueUrl": url, "MessageBody": body}
    if fifo:
        kw["MessageGroupId"] = group or f"g-{uuid.uuid4().hex[:8]}"
        kw["MessageDeduplicationId"] = uuid.uuid4().hex
    return sqs.send_message(**kw)


def malformed_payloads(run_id):
    """14 intentionally malformed messages -> list of (label, body)."""
    def good(n):
        return {"orderId": f"{run_id}-bad{n:02d}", "customerId": "cust-bad",
                "items": [{"sku": "SKU-1", "qty": 1, "price": 9.5}], "runId": run_id}
    cases = [("not_json", "this is {not json"), ("whitespace_only", "   "),
             ("json_array", "[1, 2, 3]"), ("json_null", "null")]

    def add(label, n, fn):
        o = good(n)
        fn(o)
        cases.append((label, json.dumps(o)))
    add("missing_orderId", 5, lambda o: o.pop("orderId"))
    add("missing_customerId", 6, lambda o: o.pop("customerId"))
    add("empty_items", 7, lambda o: o.update(items=[]))
    add("items_not_list", 8, lambda o: o.update(items="abc"))
    add("negative_qty", 9, lambda o: o["items"][0].update(qty=-3))
    add("qty_is_string", 10, lambda o: o["items"][0].update(qty="two"))
    add("qty_is_float", 11, lambda o: o["items"][0].update(qty=1.5))
    add("negative_price", 12, lambda o: o["items"][0].update(price=-1))
    add("missing_sku", 13, lambda o: o["items"][0].pop("sku"))
    add("orderId_too_long", 14, lambda o: o.update(orderId="x" * 300))
    return cases
