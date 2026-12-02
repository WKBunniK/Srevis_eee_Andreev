from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

from app.codec import Codec
from app.common import BROKERS, DLQ, TOPIC
from app.store import connect


def main():
    admin = AdminClient({"bootstrap.servers": BROKERS})
    existing = admin.list_topics(timeout=20).topics
    for topic in (TOPIC, DLQ):
        if topic not in existing:
            admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()
        elif len(existing[topic].partitions) != 1:
            raise RuntimeError(f"{topic} must have exactly one partition")
    Codec().register()
    cluster, session = connect(keyspace=None)
    try:
        for path in sorted(Path("migrations").glob("*.cql")):
            for statement in path.read_text().split(";"):
                if statement.strip():
                    session.execute(statement)
    finally:
        cluster.shutdown()
    print("Topics, Avro schema and Cassandra tables are ready", flush=True)


if __name__ == "__main__":
    main()
