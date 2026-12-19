import json
import sys
import pathlib

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "scripts"))
from lab_common import malformed_payloads  # noqa: E402


def rec(body, mid="m1", receive=1, group=None):
    attrs = {"ApproximateReceiveCount": str(receive), "SentTimestamp": "1700000000000"}
    if group:
        attrs["MessageGroupId"] = group
    return {"messageId": mid, "body": body if isinstance(body, str) else json.dumps(body), "attributes": attrs}


def good(oid="o-1", **extra):
    o = {"orderId": oid, "customerId": "c-1", "items": [{"sku": "A", "qty": 2, "price": 4.5}], "runId": "r1"}
    o.update(extra)
    return o


def failed_ids(result):
    return [f["itemIdentifier"] for f in result["batchItemFailures"]]


def test_valid_order_is_stored(make_processor, ddb):
    p = make_processor()
    assert p.handler({"Records": [rec(good())]}) == {"batchItemFailures": []}
    item = ddb.get_item(Key={"orderId": "o-1"})["Item"]
    assert item["total"] == 9 and item["status"] == "PROCESSED" and item["runId"] == "r1"
    assert item["latencyMs"] > 0


def test_idempotent_redelivery_does_not_duplicate(make_processor, ddb):
    p = make_processor()
    p.handler({"Records": [rec(good(), mid="a")]})
    first = ddb.get_item(Key={"orderId": "o-1"})["Item"]
    # same order delivered again (different messageId, higher receive count)
    res = p.handler({"Records": [rec(good(), mid="b", receive=2)]})
    assert res["batchItemFailures"] == []            # duplicate = success, message is deleted
    assert ddb.scan()["Count"] == 1
    assert ddb.get_item(Key={"orderId": "o-1"})["Item"]["messageId"] == first["messageId"] == "a"


def test_at_least_10_malformed_orders_do_not_crash(make_processor, ddb):
    p = make_processor()
    cases = malformed_payloads("t")
    assert len(cases) >= 10
    records = [rec(body, mid=f"bad{i}") for i, (_, body) in enumerate(cases)]
    res = p.handler({"Records": records})              # must not raise
    assert sorted(failed_ids(res)) == sorted(r["messageId"] for r in records)
    assert ddb.scan()["Count"] == 0


def test_mixed_batch_only_bad_ones_fail(make_processor, ddb):
    p = make_processor()
    recs = [rec(good("ok-1"), "m1"), rec("not json", "m2"), rec(good("ok-2"), "m3")]
    res = p.handler({"Records": recs})
    assert failed_ids(res) == ["m2"]
    assert ddb.scan()["Count"] == 2


def test_fifo_failure_blocks_rest_of_group(make_processor, ddb):
    p = make_processor("fifo")
    recs = [rec(good("a"), "m1", group="g1"), rec("bad", "m2", group="g1"),
            rec(good("c"), "m3", group="g1"), rec(good("d"), "m4", group="g2")]
    res = p.handler({"Records": recs})
    assert failed_ids(res) == ["m2", "m3"]
    assert {i["orderId"] for i in ddb.scan()["Items"]} == {"a", "d"}


def test_transient_failure_then_success(make_processor, ddb):
    p = make_processor()
    o = good("t-1", _simulate={"failUntilReceive": 3})
    assert failed_ids(p.handler({"Records": [rec(o, "m", receive=1)]})) == ["m"]
    assert failed_ids(p.handler({"Records": [rec(o, "m", receive=2)]})) == ["m"]
    assert failed_ids(p.handler({"Records": [rec(o, "m", receive=3)]})) == []
    assert ddb.get_item(Key={"orderId": "t-1"})["Item"]["receiveCount"] == 3
    assert "_simulate" not in ddb.get_item(Key={"orderId": "t-1"})["Item"]


def test_crash_simulation_raises_only_when_enabled(make_processor, ddb):
    o = good("c-1", _simulate={"crash": True})
    with pytest.raises(RuntimeError):
        make_processor(simulate="true").handler({"Records": [rec(o)]})
    # disabled -> the order is just processed normally
    assert make_processor(simulate="false").handler({"Records": [rec(o)]}) == {"batchItemFailures": []}


def test_dynamodb_outage_becomes_batch_failure(make_processor, monkeypatch):
    p = make_processor()

    class Boom:
        def put_item(self, **kw):
            raise RuntimeError("ddb down")
    monkeypatch.setattr(p, "_table", Boom())
    assert failed_ids(p.handler({"Records": [rec(good())]})) == ["m1"]
