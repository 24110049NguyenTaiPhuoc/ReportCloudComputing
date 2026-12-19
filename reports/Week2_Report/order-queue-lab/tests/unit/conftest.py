import importlib.util
import os
import pathlib

import boto3
import pytest
from moto import mock_aws

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(autouse=True)
def aws_env(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x",
                 "AWS_DEFAULT_REGION": "us-east-1", "AWS_SESSION_TOKEN": "x"}.items():
        monkeypatch.setenv(k, v)


@pytest.fixture
def ddb():
    with mock_aws():
        client = boto3.resource("dynamodb")
        client.create_table(
            TableName="orders-test", BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[{"AttributeName": "orderId", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "orderId", "KeyType": "HASH"}])
        yield client.Table("orders-test")


@pytest.fixture
def make_processor(ddb, monkeypatch):
    def _make(kind="standard", simulate="true"):
        monkeypatch.setenv("TABLE_NAME", "orders-test")
        monkeypatch.setenv("QUEUE_KIND", kind)
        monkeypatch.setenv("ALLOW_SIMULATION", simulate)
        return _load(f"processor_{kind}_{simulate}", ROOT / "src/processor/app.py")
    return _make


@pytest.fixture
def queues(monkeypatch):
    with mock_aws():
        sqs = boto3.client("sqs")
        std = sqs.create_queue(QueueName="std")["QueueUrl"]
        fifo = sqs.create_queue(QueueName="f.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
        monkeypatch.setenv("STANDARD_QUEUE_URL", std)
        monkeypatch.setenv("FIFO_QUEUE_URL", fifo)
        mod = _load("producer_mod", ROOT / "src/producer/app.py")
        yield sqs, std, fifo, mod
