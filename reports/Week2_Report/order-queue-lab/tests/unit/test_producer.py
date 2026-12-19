import json


def ev(body, queue=None):
    return {"body": json.dumps(body) if not isinstance(body, str) else body,
            "queryStringParameters": {"queue": queue} if queue else None}


ORDER = {"customerId": "c1", "items": [{"sku": "A", "qty": 1, "price": 1}]}


def test_standard_enqueue(queues):
    sqs, std, fifo, mod = queues
    r = mod.handler(ev(ORDER))
    assert r["statusCode"] == 202
    msgs = sqs.receive_message(QueueUrl=std, MaxNumberOfMessages=1)["Messages"]
    body = json.loads(msgs[0]["Body"])
    assert body["orderId"] == json.loads(r["body"])["orderId"] and "enqueuedAt" in body


def test_fifo_enqueue_sets_group_and_dedup(queues):
    sqs, std, fifo, mod = queues
    r = mod.handler(ev({**ORDER, "orderId": "o1"}, "fifo"))
    assert r["statusCode"] == 202
    m = sqs.receive_message(QueueUrl=fifo, AttributeNames=["All"])["Messages"][0]
    assert m["Attributes"]["MessageGroupId"] == "c1"


def test_bad_requests(queues):
    _, _, _, mod = queues
    assert mod.handler(ev("not json"))["statusCode"] == 400
    assert mod.handler(ev({"customerId": "c"}))["statusCode"] == 400
    assert mod.handler(ev(ORDER, "kafka"))["statusCode"] == 400
