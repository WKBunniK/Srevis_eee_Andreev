from datetime import datetime, timezone
from uuid import uuid4

from fastapi import FastAPI, HTTPException

from app.codec import Codec
from app.common import TOPIC, make_producer, publish

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
codec = Codec()
producer = make_producer()


@app.post("/events", status_code=202)
def send_event(event: dict):
    event.setdefault("event_id", str(uuid4()))
    event.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    try:
        raw = codec.encode(event)
    except (ValueError, TypeError, KeyError) as error:
        raise HTTPException(422, str(error)) from error
    try:
        metadata = publish(producer, TOPIC, "warehouse", raw)
    except Exception as error:
        raise HTTPException(503, str(error)) from error
    return {"event_id": event["event_id"], "timestamp": event["timestamp"], **metadata}
