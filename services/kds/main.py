import asyncio
import json
import os
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda-0:9092")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "kds-consumer-group")
TOPIC_CREATED = os.getenv("KAFKA_TOPIC_ORDERS_CREATED", "orders.created")
TOPIC_STATUS = os.getenv("KAFKA_TOPIC_ORDERS_STATUS", "orders.status-changed")

active_sockets: set[WebSocket] = set()
recent_events: list[dict] = []
kds_orders: dict[str, dict] = {}


def apply_event_to_state(wrapped_message: dict):
    recent_events.append(wrapped_message)
    if len(recent_events) > 100:
        del recent_events[:-100]

    payload = wrapped_message.get("payload") or {}
    event_type = payload.get("event")
    data = payload.get("data") or {}
    order_id = data.get("order_id")

    if not order_id:
        return

    if event_type == "order.created":
        kds_orders[order_id] = data
    elif event_type == "order.status_changed":
        if order_id in kds_orders:
            kds_orders[order_id]["status"] = data.get("status", kds_orders[order_id].get("status"))
        else:
            kds_orders[order_id] = data


async def broadcast_to_kds(message: dict):
    apply_event_to_state(message)

    stale: list[WebSocket] = []
    for ws in list(active_sockets):
        try:
            await ws.send_json(message)
        except Exception:
            stale.append(ws)

    for ws in stale:
        active_sockets.discard(ws)


async def consume_kafka_events():
    brokers = [b.strip() for b in KAFKA_BROKERS.split(",") if b.strip()]
    consumer = AIOKafkaConsumer(
        TOPIC_CREATED,
        TOPIC_STATUS,
        bootstrap_servers=brokers,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
    )

    for attempt in range(15):
        try:
            await consumer.start()
            break
        except Exception:
            if attempt == 14:
                raise
            await asyncio.sleep(2)

    try:
        async for msg in consumer:
            wrapped = {
                "topic": msg.topic,
                "key": msg.key.decode("utf-8") if msg.key else None,
                "payload": msg.value,
            }
            await broadcast_to_kds(wrapped)
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    consumer_task = asyncio.create_task(consume_kafka_events())
    try:
        yield
    finally:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="KDS Service", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",
        "http://localhost:3001",
        "https://localhost:3000",
        "https://localhost:3001",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "kds-service",
        "consumer_group": CONSUMER_GROUP,
        "connected_kds_clients": len(active_sockets),
        "tracked_orders": len(kds_orders),
    }


@app.get("/api/kds/orders")
def get_kds_orders():
    return {"orders": list(kds_orders.values())}


@app.get("/api/kds/events")
def get_recent_events():
    return {"events": recent_events}


@app.websocket("/ws/kds")
async def kds_websocket(websocket: WebSocket):
    await websocket.accept()
    active_sockets.add(websocket)
    try:
        await websocket.send_json(
            {
                "type": "snapshot",
                "orders": list(kds_orders.values()),
                "events": recent_events,
            }
        )
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        active_sockets.discard(websocket)