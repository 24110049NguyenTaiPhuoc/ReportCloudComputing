"""Automated produce/consume tests against a DEPLOYED stack (run by CodeBuild after deploy,
or by hand:  STACK_NAME=orders-app python -m pytest tests/integration -q)."""
import json
import os
import time
import urllib.request
import urllib.error
import uuid

import boto3
import pytest

STACK = os.environ.get("STACK_NAME", "orders-ci")


@pytest.fixture(scope="session")
def env():
    outs = boto3.client("cloudformation").describe_stacks(StackName=STACK)["Stacks"][0]["Outputs"]
    o = {x["OutputKey"]: x["OutputValue"] for x in outs}
    o["table"] = boto3.resource("dynamodb").Table(o["TableName"])
    o["sqs"] = boto3.client("sqs")
    return o


def post(api, queue, order):
    req = urllib.request.Request(f"{api}?queue={queue}", data=json.dumps(order).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.status, json.loads(r.read())


def wait_item(table, oid, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        it = table.get_item(Key={"orderId": oid}).get("Item")
        if it:
            return it
        time.sleep(3)
    return None


def order(oid):
    return {"orderId": oid, "customerId": "ci", "runId": "ci", "items": [{"sku": "S", "qty": 2, "price": 3}]}


@pytest.mark.parametrize("queue", ["standard", "fifo"])
def test_produce_consume_roundtrip(env, queue):
    oid = f"ci-{queue}-{uuid.uuid4().hex[:8]}"
    status, body = post(env["ApiUrl"], queue, order(oid))
    assert status == 202 and body["orderId"] == oid
    item = wait_item(env["table"], oid)
    assert item is not None, "order was not consumed within 120 s"
    assert item["queueKind"] == queue and int(item["total"]) == 6


def test_api_rejects_garbage(env):
    with pytest.raises(urllib.error.HTTPError) as e:
        post(env["ApiUrl"], "standard", {"nope": 1})
    assert e.value.code == 400


def test_duplicate_message_is_idempotent(env):
    oid = f"ci-dup-{uuid.uuid4().hex[:8]}"
    for _ in range(2):
        env["sqs"].send_message(QueueUrl=env["StandardQueueUrl"], MessageBody=json.dumps(order(oid)))
    assert wait_item(env["table"], oid)
    time.sleep(10)
    rows = env["table"].scan(FilterExpression="orderId = :o", ExpressionAttributeValues={":o": oid})["Items"]
    assert len(rows) == 1


def test_malformed_message_reaches_dlq_and_consumer_survives(env):
    before = int(env["sqs"].get_queue_attributes(QueueUrl=env["StandardDlqUrl"], AttributeNames=["ApproximateNumberOfMessages"])
                 ["Attributes"]["ApproximateNumberOfMessages"])
    env["sqs"].send_message(QueueUrl=env["StandardQueueUrl"], MessageBody="{{ definitely not json")
    good = f"ci-after-bad-{uuid.uuid4().hex[:8]}"
    post(env["ApiUrl"], "standard", order(good))
    assert wait_item(env["table"], good), "valid order after a poison message was not processed"
    end = time.time() + 240          # 3 receives x 30 s visibility + slack
    while time.time() < end:
        now = int(env["sqs"].get_queue_attributes(QueueUrl=env["StandardDlqUrl"], AttributeNames=["ApproximateNumberOfMessages"])
                  ["Attributes"]["ApproximateNumberOfMessages"])
        if now > before:
            return
        time.sleep(10)
    pytest.fail("malformed message never reached the DLQ")
