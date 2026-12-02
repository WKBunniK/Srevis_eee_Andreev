import json
from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator


class InvalidEvent(ValueError):
    pass


class Item(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: str = Field(min_length=1)
    zone_id: str = Field(min_length=1)
    quantity: StrictInt = Field(gt=0)


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: str = Field(min_length=1)
    event_type: Literal[
        "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
        "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
    ]
    timestamp: datetime
    product_id: str | None = None
    zone_id: str | None = None
    from_zone: str | None = None
    to_zone: str | None = None
    quantity: StrictInt | None = None
    counted_quantity: StrictInt | None = None
    order_id: str | None = None
    items: list[Item] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_operation(self):
        if self.timestamp.tzinfo is None:
            raise ValueError("timestamp must include a timezone")
        if self.timestamp < datetime(1970, 1, 1, tzinfo=timezone.utc):
            raise ValueError("timestamp must be on or after 1970-01-01")
        if self.event_type.startswith("ORDER_"):
            if not self.order_id:
                raise ValueError("order_id is required")
            if self.event_type == "ORDER_CREATED" and not self.items:
                raise ValueError("Order must contain items")
        else:
            if not self.product_id:
                raise ValueError("product_id is required")
            if self.event_type == "PRODUCT_MOVED":
                if not self.from_zone or not self.to_zone or self.from_zone == self.to_zone:
                    raise ValueError("Movement requires two different zones")
            elif not self.zone_id:
                raise ValueError("zone_id is required")
            if self.event_type == "INVENTORY_COUNTED":
                if self.counted_quantity is None or self.counted_quantity < 0:
                    raise ValueError("counted_quantity must be nonnegative")
            elif self.quantity is None or self.quantity <= 0:
                raise ValueError("quantity must be positive")
        return self

    @property
    def timestamp_us(self):
        delta = self.timestamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


class State:
    def __init__(self, store):
        self.store = store

    def handle(self, payload):
        event = Event.model_validate(payload)
        previous = self.store.get_event(event.event_id)
        if previous and previous["status"] != "PENDING":
            return "DUPLICATE"
        if previous:
            plan = json.loads(previous["plan_json"])
            timestamp = previous["write_timestamp"]
        else:
            plan = self.plan(event)
            timestamp = event.timestamp_us
            self.store.save_plan(event.event_id, plan, timestamp)
        self.store.apply_plan(plan, timestamp)
        status = "APPLIED" if plan else "IGNORED"
        self.store.finish(event.event_id, status)
        return status

    def plan(self, event):
        order = None
        items = event.items
        if event.event_type.startswith("ORDER_"):
            order = self.store.get_order(event.order_id)
            if order and event.timestamp_us <= order["last_event_timestamp"]:
                return {}
            if event.event_type == "ORDER_CREATED" and order:
                raise InvalidEvent("Order already exists")
            if event.event_type == "ORDER_COMPLETED":
                if not order or order["status"] != "CREATED":
                    raise InvalidEvent("Order does not exist or is already completed")
                items = [Item.model_validate(item) for item in json.loads(order["items_json"])]
            product_ids = {item.product_id for item in items}
        else:
            product_ids = {event.product_id}
        products = {pid: self.store.get_product(pid) for pid in sorted(product_ids)}
        if any(event.timestamp_us <= row["last_event_timestamp"] for row in products.values()):
            return {}
        inventory = {}

        def change(product_id, zone_id, available=0, reserved=0, counted=None):
            key = product_id, zone_id
            if key not in inventory:
                inventory[key] = self.store.get_inventory(*key)
            row = inventory[key]
            if counted is not None:
                available = counted - row["available_quantity"]
            row["available_quantity"] += available
            row["reserved_quantity"] += reserved
            if row["available_quantity"] < 0 or row["reserved_quantity"] < 0:
                raise InvalidEvent(f"Insufficient stock or reserve: {product_id}/{zone_id}")
            product = products[product_id]
            product["total_available"] += available
            product["total_reserved"] += reserved
            if max(row["available_quantity"], row["reserved_quantity"],
                   product["total_available"], product["total_reserved"]) > 2**63 - 1:
                raise InvalidEvent("Quantity exceeds Cassandra bigint range")

        match event.event_type:
            case "PRODUCT_RECEIVED":
                change(event.product_id, event.zone_id, available=event.quantity)
            case "PRODUCT_SHIPPED":
                change(event.product_id, event.zone_id, available=-event.quantity)
            case "PRODUCT_RESERVED":
                change(event.product_id, event.zone_id, available=-event.quantity, reserved=event.quantity)
            case "PRODUCT_RELEASED":
                change(event.product_id, event.zone_id, available=event.quantity, reserved=-event.quantity)
            case "PRODUCT_MOVED":
                change(event.product_id, event.from_zone, available=-event.quantity)
                change(event.product_id, event.to_zone, available=event.quantity)
            case "INVENTORY_COUNTED":
                change(event.product_id, event.zone_id, counted=event.counted_quantity)
            case "ORDER_CREATED":
                for item in items:
                    change(item.product_id, item.zone_id, available=-item.quantity, reserved=item.quantity)
            case "ORDER_COMPLETED":
                for item in items:
                    change(item.product_id, item.zone_id, reserved=-item.quantity)
        plan = {"inventory": list(inventory.values()), "products": list(products.values()), "order": None}
        if event.event_type.startswith("ORDER_"):
            plan["order"] = {
                "order_id": event.order_id,
                "status": "CREATED" if event.event_type == "ORDER_CREATED" else "COMPLETED",
                "items": [item.model_dump() for item in items],
            }
        return plan
