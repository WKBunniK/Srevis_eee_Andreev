import os
import sys

import httpx
from confluent_kafka import Consumer, TopicPartition

from app.common import BROKERS, GROUP, TOPIC
from app.store import Store
from tests.conftest import assert_stock, committed, event, wait_for


def main():
    stage, token = sys.argv[1:]
    offsets = Consumer({"bootstrap.servers": BROKERS, "group.id": GROUP, "enable.auto.commit": False})
    with httpx.Client(base_url=os.getenv("PRODUCER_URL", "http://producer:8000"), timeout=30) as client:
        if stage in ("seed", "queue"):
            kind, quantity = ("PRODUCT_RECEIVED", 100) if stage == "seed" else ("PRODUCT_SHIPPED", 20)
            payload = event(kind, product_id=token, zone_id="A", quantity=quantity, event_id=f"{token}-{stage}")
            response = client.post("/events", json=payload)
            response.raise_for_status()
            offset = response.json()["offset"]
            if stage == "seed":
                wait_for(lambda: committed(offsets) > offset)
            else:
                assert committed(offsets) <= offset
                print("Queued event remains uncommitted while consumer is stopped")
        store = Store()
        try:
            if stage == "verify":
                wait_for(lambda: (store.get_event(f"{token}-queue") or {}).get("status") == "APPLIED")
                head = offsets.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)[1]
                wait_for(lambda: committed(offsets) == head)
            assert_stock(store, token, {"A": (80 if stage == "verify" else 100, 0)})
            print(f"Restart check {stage}: OK")
        finally:
            store.close()
            offsets.close()


if __name__ == "__main__":
    main()
