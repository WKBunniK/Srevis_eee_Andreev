import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import httpx
import pytest
from confluent_kafka import Consumer, TopicPartition

from app.common import BROKERS, GROUP, TOPIC
from app.store import Store


def wait_for(check, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.1)
    raise AssertionError("Condition did not become true before timeout")


def event(event_type="PRODUCT_RECEIVED", **fields):
    return {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **fields,
    }


@pytest.fixture(scope="session")
def store():
    value = Store()
    yield value
    value.close()


@pytest.fixture(scope="session")
def client():
    with httpx.Client(base_url=os.getenv("PRODUCER_URL", "http://producer:8000"), timeout=30) as value:
        def ready():
            try:
                return value.get("/events").status_code == 405
            except httpx.TransportError:
                return False
        wait_for(ready)
        yield value


@pytest.fixture(scope="session")
def offsets():
    value = Consumer({"bootstrap.servers": BROKERS, "group.id": GROUP, "enable.auto.commit": False})
    yield value
    value.close()


def committed(offsets):
    return offsets.committed([TopicPartition(TOPIC, 0)], timeout=10)[0].offset


@pytest.fixture
def send(client, offsets):
    def publish(payload):
        response = client.post("/events", json=payload)
        assert response.status_code == 202, response.text
        metadata = response.json()
        wait_for(lambda: committed(offsets) > metadata["offset"])
        return metadata
    return publish


def assert_stock(store, product_id, expected):
    rows = list(store.execute(
        "SELECT * FROM inventory_by_product_zone WHERE product_id = ?", (product_id,)
    ))
    actual = {row["zone_id"]: (row["available_quantity"], row["reserved_quantity"]) for row in rows}
    assert actual == expected
    product = store.get_product(product_id)
    assert product["total_available"] == sum(value[0] for value in expected.values())
    assert product["total_reserved"] == sum(value[1] for value in expected.values())
    for zone_id, quantity in expected.items():
        rows = store.execute("SELECT * FROM inventory_by_zone WHERE zone_id = ?", (zone_id,))
        row = next(row for row in rows if row["product_id"] == product_id)
        assert (row["available_quantity"], row["reserved_quantity"]) == quantity
