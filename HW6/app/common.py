import os

from confluent_kafka import Producer

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"


def make_producer():
    return Producer({
        "bootstrap.servers": BROKERS,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 15000,
    })


def publish(producer, topic, key, value):
    result = []

    def delivered(error, message):
        result.append((error, message))

    producer.produce(topic, key=key, value=value, on_delivery=delivered)
    producer.flush(20)
    if not result:
        raise RuntimeError("Kafka delivery timeout")
    error, message = result[0]
    if error:
        raise RuntimeError(str(error))
    return {"partition": message.partition(), "offset": message.offset()}
