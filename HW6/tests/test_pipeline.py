import json
from uuid import uuid4

import httpx
import pytest
from confluent_kafka import Consumer, TopicPartition

from app.common import BROKERS, DLQ, REGISTRY, TOPIC
from app.state import State
from app.store import Store
from tests.conftest import assert_stock, event, wait_for


def test_basic_cycle(send, store):
    product, order = str(uuid4()), str(uuid4())
    send(event(product_id=product, zone_id="A", quantity=100))
    assert_stock(store, product, {"A": (100, 0)})
    send(event("PRODUCT_RESERVED", product_id=product, zone_id="A", quantity=30))
    assert_stock(store, product, {"A": (70, 30)})
    send(event("PRODUCT_MOVED", product_id=product, from_zone="A", to_zone="B", quantity=20))
    assert_stock(store, product, {"A": (50, 30), "B": (20, 0)})
    send(event("PRODUCT_SHIPPED", product_id=product, zone_id="A", quantity=10))
    assert_stock(store, product, {"A": (40, 30), "B": (20, 0)})
    send(event("ORDER_CREATED", order_id=order, items=[{
        "product_id": product, "zone_id": "A", "quantity": 15,
    }]))
    assert store.get_order(order)["status"] == "CREATED"
    assert_stock(store, product, {"A": (25, 45), "B": (20, 0)})
    send(event("ORDER_COMPLETED", order_id=order))
    assert store.get_order(order)["status"] == "COMPLETED"
    assert_stock(store, product, {"A": (25, 30), "B": (20, 0)})
    send(event("PRODUCT_RELEASED", product_id=product, zone_id="A", quantity=10))
    assert_stock(store, product, {"A": (35, 20), "B": (20, 0)})
    send(event("INVENTORY_COUNTED", product_id=product, zone_id="A", counted_quantity=7))
    assert_stock(store, product, {"A": (7, 20), "B": (20, 0)})


def test_duplicate_after_newer_event(send, store):
    product = str(uuid4())
    received = event(product_id=product, zone_id="A", quantity=50)
    send(received)
    send(received)
    assert_stock(store, product, {"A": (50, 0)})
    send(event("PRODUCT_SHIPPED", product_id=product, zone_id="A", quantity=10))
    send(received)
    assert_stock(store, product, {"A": (40, 0)})


def test_out_of_order(send, store):
    product = str(uuid4())
    send(event(product_id=product, zone_id="A", quantity=100, timestamp="2026-04-01T12:00:00Z"))
    send(event("PRODUCT_SHIPPED", product_id=product, zone_id="A", quantity=20,
               timestamp="2026-04-01T12:05:00Z"))
    for timestamp in ("2026-04-01T12:02:00Z", "2026-04-01T12:05:00Z"):
        old = event(product_id=product, zone_id="A", quantity=50, timestamp=timestamp)
        send(old)
        assert store.get_event(old["event_id"])["status"] == "IGNORED"
    assert_stock(store, product, {"A": (80, 0)})


def test_multi_product_order_and_duplicate_items(send, store):
    first, second, order = str(uuid4()), str(uuid4()), str(uuid4())
    for product in (first, second):
        send(event(product_id=product, zone_id="A", quantity=100))
    created = event("ORDER_CREATED", order_id=order, items=[
        {"product_id": first, "zone_id": "A", "quantity": 10},
        {"product_id": second, "zone_id": "A", "quantity": 20},
        {"product_id": first, "zone_id": "A", "quantity": 5},
    ])
    send(created)
    send(created)
    assert_stock(store, first, {"A": (85, 15)})
    assert_stock(store, second, {"A": (80, 20)})
    completed = event("ORDER_COMPLETED", order_id=order)
    send(completed)
    send(completed)
    assert_stock(store, first, {"A": (85, 0)})
    assert_stock(store, second, {"A": (80, 0)})


def read_dlq(source_offset):
    consumer = Consumer({
        "bootstrap.servers": BROKERS, "group.id": f"dlq-test-{uuid4()}", "enable.auto.commit": False,
    })
    consumer.assign([TopicPartition(DLQ, 0, 0)])
    try:
        def matching():
            message = consumer.poll(1)
            if message and not message.error():
                record = json.loads(message.value())
                if record["kafka_metadata"]["offset"] == source_offset:
                    return record
        return wait_for(matching)
    finally:
        consumer.close()


def test_dlq_and_continue(send, store):
    product = str(uuid4())
    send(event(product_id=product, zone_id="A", quantity=100))
    invalid = event("PRODUCT_SHIPPED", product_id=product, zone_id="A", quantity=-5)
    metadata = send(invalid)
    record = read_dlq(metadata["offset"])
    for key, value in invalid.items():
        assert record["original_event"][key] == value
    assert record["error_code"] == "VALIDATION_ERROR"
    assert record["error_reason"] and record["failed_at"]
    assert record["kafka_metadata"] == {"topic": TOPIC, "partition": 0, "offset": metadata["offset"]}
    assert_stock(store, product, {"A": (100, 0)})
    send(event(product_id=product, zone_id="A", quantity=5))
    assert_stock(store, product, {"A": (105, 0)})


def test_invalid_order_has_no_partial_reservation(send, store):
    product, order = str(uuid4()), str(uuid4())
    send(event(product_id=product, zone_id="A", quantity=100))
    metadata = send(event("ORDER_CREATED", order_id=order, items=[
        {"product_id": product, "zone_id": "A", "quantity": 30},
        {"product_id": product, "zone_id": "B", "quantity": 5},
    ]))
    assert read_dlq(metadata["offset"])["error_code"] == "VALIDATION_ERROR"
    assert store.get_order(order) is None
    assert_stock(store, product, {"A": (100, 0)})


def test_resume_after_interrupted_write(store, monkeypatch):
    product = str(uuid4())
    payload = event(product_id=product, zone_id="A", quantity=50)
    original = store.apply_plan

    def fail(*args):
        original(*args)
        raise RuntimeError("Injected interruption")

    with monkeypatch.context() as patch:
        patch.setattr(store, "apply_plan", fail)
        with pytest.raises(RuntimeError, match="Injected interruption"):
            State(store).handle(payload)
    restarted = Store()
    try:
        assert State(restarted).handle(payload) in ("APPLIED", "DUPLICATE")
        assert State(restarted).handle(payload) == "DUPLICATE"
    finally:
        restarted.close()
    assert_stock(store, product, {"A": (50, 0)})


def test_registered_avro_schema():
    with httpx.Client(base_url=REGISTRY) as client:
        assert client.get(f"/config/{TOPIC}-value").json()["compatibilityLevel"] == "BACKWARD"
        versions = client.get(f"/subjects/{TOPIC}-value/versions").json()
        assert versions == [1]
        schema = client.get(f"/subjects/{TOPIC}-value/versions/1").json()
        assert json.loads(schema["schema"])["name"] == "WarehouseEvent"
