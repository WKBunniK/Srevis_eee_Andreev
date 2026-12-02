import io
import json
import struct
from pathlib import Path

import httpx
from fastavro import parse_schema, schemaless_reader, schemaless_writer

from app.common import REGISTRY, TOPIC


class DecodeError(ValueError):
    pass


class Codec:
    def __init__(self):
        self.client = httpx.Client(base_url=REGISTRY, timeout=10)
        self.schemas = {}
        self.schema_id = None

    def register(self):
        schema = Path("schemas/warehouse_event_v1.avsc").read_text()
        response = self.client.put(
            f"/config/{TOPIC}-value", json={"compatibility": "BACKWARD"}
        )
        response.raise_for_status()
        response = self.client.post(
            f"/subjects/{TOPIC}-value/versions", json={"schema": schema}
        )
        response.raise_for_status()
        self.schema_id = response.json()["id"]
        self.schemas[self.schema_id] = parse_schema(json.loads(schema))

    def encode(self, event):
        if self.schema_id is None:
            self.register()
        schema = self.schemas[self.schema_id]
        unknown = set(event) - {field["name"] for field in schema["fields"]}
        if unknown:
            raise ValueError(f"Unknown fields: {sorted(unknown)}")
        buffer = io.BytesIO()
        buffer.write(struct.pack(">bI", 0, self.schema_id))
        schemaless_writer(buffer, schema, event)
        return buffer.getvalue()

    def decode(self, raw):
        if not raw or len(raw) < 5 or raw[0] != 0:
            raise DecodeError("Invalid Confluent Avro header")
        schema_id = struct.unpack(">I", raw[1:5])[0]
        if schema_id not in self.schemas:
            response = self.client.get(f"/schemas/ids/{schema_id}")
            if response.status_code == 404:
                raise DecodeError(f"Unknown schema id: {schema_id}")
            response.raise_for_status()
            self.schemas[schema_id] = parse_schema(json.loads(response.json()["schema"]))
        try:
            buffer = io.BytesIO(raw[5:])
            event = schemaless_reader(buffer, self.schemas[schema_id])
            if buffer.read():
                raise ValueError("Trailing bytes in Avro message")
            return event
        except Exception as error:
            raise DecodeError(str(error)) from error
