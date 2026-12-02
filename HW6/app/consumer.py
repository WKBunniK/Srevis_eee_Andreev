import base64
import json
import logging
import signal
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException
from pydantic import ValidationError

from app.codec import Codec, DecodeError
from app.common import BROKERS, DLQ, GROUP, TOPIC, make_producer, publish
from app.state import InvalidEvent, State
from app.store import Store

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("warehouse")


def handle_message(message, codec, state, producer):
    event = None
    try:
        event = codec.decode(message.value())
        status = state.handle(event)
    except (DecodeError, ValidationError, InvalidEvent) as error:
        record = {
            "original_event": event if event is not None else {
                "raw_base64": base64.b64encode(message.value() or b"").decode(),
            },
            "error_reason": str(error),
            "error_code": "DECODE_ERROR" if isinstance(error, DecodeError) else "VALIDATION_ERROR",
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {
                "topic": message.topic(), "partition": message.partition(), "offset": message.offset(),
            },
        }
        publish(producer, DLQ, f"{message.topic()}:{message.partition()}:{message.offset()}",
                json.dumps(record).encode())
        status = "DLQ"
    event = event if isinstance(event, dict) else {}
    logger.info("event_id=%s event_type=%s partition=%s offset=%s status=%s",
                event.get("event_id"), event.get("event_type"), message.partition(), message.offset(), status)


def main():
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": GROUP,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 60000,
    })
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    store = None
    try:
        store = Store()
        codec, producer, state = Codec(), make_producer(), State(store)
        consumer.subscribe([TOPIC])
        while running:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            handle_message(message, codec, state, producer)
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        if store:
            store.close()


if __name__ == "__main__":
    main()
