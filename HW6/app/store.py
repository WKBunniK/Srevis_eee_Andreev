import json
import os

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.policies import RoundRobinPolicy
from cassandra.query import BatchStatement, BatchType, dict_factory


def connect(keyspace="warehouse"):
    cluster = Cluster(
        os.getenv("CASSANDRA_HOSTS", "cassandra").split(","),
        load_balancing_policy=RoundRobinPolicy(),
        protocol_version=4,
    )
    session = cluster.connect(keyspace)
    session.default_consistency_level = ConsistencyLevel.ONE
    session.default_timeout = 15
    session.row_factory = dict_factory
    return cluster, session


class Store:
    def __init__(self):
        self.cluster, self.session = connect()
        self.statements = {}

    def prepared(self, query):
        if query not in self.statements:
            self.statements[query] = self.session.prepare(query)
        return self.statements[query]

    def execute(self, query, parameters):
        return self.session.execute(self.prepared(query), parameters)

    def get_event(self, event_id):
        return self.execute(
            "SELECT * FROM processed_events WHERE event_id = ?", (event_id,)
        ).one()

    def get_order(self, order_id):
        return self.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).one()

    def get_product(self, product_id):
        return self.execute(
            "SELECT * FROM inventory_by_product WHERE product_id = ?", (product_id,)
        ).one() or {
            "product_id": product_id,
            "total_available": 0,
            "total_reserved": 0,
            "last_event_timestamp": -1,
        }

    def get_inventory(self, product_id, zone_id):
        return self.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?",
            (product_id, zone_id),
        ).one() or {
            "product_id": product_id,
            "zone_id": zone_id,
            "available_quantity": 0,
            "reserved_quantity": 0,
        }

    def save_plan(self, event_id, plan, timestamp):
        self.execute(
            "INSERT INTO processed_events (event_id, status, plan_json, write_timestamp) "
            "VALUES (?, 'PENDING', ?, ?)",
            (event_id, json.dumps(plan), timestamp),
        )

    def apply_plan(self, plan, timestamp):
        if not plan:
            return
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.ONE)
        for row in plan["inventory"]:
            for table in ("inventory_by_product_zone", "inventory_by_zone"):
                batch.add(self.prepared(
                    f"INSERT INTO {table} (product_id, zone_id, available_quantity, reserved_quantity) "
                    "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
                ), (row["product_id"], row["zone_id"], row["available_quantity"], row["reserved_quantity"], timestamp))
        for row in plan["products"]:
            batch.add(self.prepared(
                "INSERT INTO inventory_by_product "
                "(product_id, total_available, total_reserved, last_event_timestamp) "
                "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
            ), (row["product_id"], row["total_available"], row["total_reserved"], timestamp, timestamp))
        if plan["order"]:
            order = plan["order"]
            batch.add(self.prepared(
                "INSERT INTO orders (order_id, status, items_json, last_event_timestamp) "
                "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
            ), (order["order_id"], order["status"], json.dumps(order["items"]), timestamp, timestamp))
        self.session.execute(batch)

    def finish(self, event_id, status):
        self.execute(
            "UPDATE processed_events SET status = ? WHERE event_id = ?", (status, event_id)
        )

    def close(self):
        self.cluster.shutdown()
