import asyncio
import json
import os
from contextlib import asynccontextmanager
from typing import Literal
from uuid import uuid4

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import httpx
from pydantic import BaseModel

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda-0:9092")
TOPIC_CREATED = os.getenv("KAFKA_TOPIC_ORDERS_CREATED", "orders.created")
TOPIC_STATUS = os.getenv("KAFKA_TOPIC_ORDERS_STATUS", "orders.status-changed")
ENTITY_SERVICE_URL = os.getenv("ENTITY_SERVICE_URL", "http://entity-service:8081")

ORDERS: dict[str, dict] = {}
producer: AIOKafkaProducer | None = None
http_client: httpx.AsyncClient | None = None


class OrderItem(BaseModel):
    item_id: str
    name: str
    price: int
    qty: int = 1


class CreateOrderRequest(BaseModel):
    table_id: str
    items: list[OrderItem]
    notes: str | None = None


class UpdateOrderStatusRequest(BaseModel):
    status: Literal["pending", "preparing", "ready", "completed", "cancelled"]


async def get_producer_with_retry() -> AIOKafkaProducer:
    brokers = [b.strip() for b in KAFKA_BROKERS.split(",") if b.strip()]
    client = AIOKafkaProducer(
        bootstrap_servers=brokers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    for attempt in range(15):
        try:
            await client.start()
            return client
        except Exception:
            if attempt == 14:
                raise
            await asyncio.sleep(2)
    return client


async def fetch_menu_catalog() -> dict[str, dict]:
    """Optional helper using HTTP/2 client to inspect current menu from entity-service."""
    if not http_client:
        return {}
    try:
        resp = await http_client.get(f"{ENTITY_SERVICE_URL}/api/menu", timeout=3.0)
        resp.raise_for_status()
        items = resp.json().get("items", [])
        return {item["id"]: item for item in items if "id" in item}
    except Exception:
        return {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer, http_client
    http_client = httpx.AsyncClient(http2=True)
    producer = await get_producer_with_retry()
    try:
        yield
    finally:
        if producer:
            await producer.stop()
        if http_client:
            await http_client.aclose()


app = FastAPI(title="Task Service", lifespan=lifespan)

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
        "service": "task-service",
        "kafka_brokers": KAFKA_BROKERS,
        "entity_service_url": ENTITY_SERVICE_URL,
    }


@app.get("/api/orders")
def list_orders(table_id: str | None = None):
    orders = list(ORDERS.values())
    if table_id:
        orders = [o for o in orders if o["table_id"] == table_id]
    return {"orders": orders}


@app.get("/api/orders/{order_id}")
def get_order(order_id: str):
    order = ORDERS.get(order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    return order


@app.post("/api/orders", status_code=201)
async def create_order(payload: CreateOrderRequest):
    catalog = await fetch_menu_catalog()
    normalized_items: list[dict] = []

    for item in payload.items:
        catalog_item = catalog.get(item.item_id)
        if catalog_item and not catalog_item.get("available", True):
            raise HTTPException(
                status_code=400,
                detail=f"Menu item '{item.item_id}' is currently unavailable",
            )
        price = catalog_item["price"] if catalog_item else item.price
        name = catalog_item["name"] if catalog_item else item.name
        normalized_items.append(
            {
                "item_id": item.item_id,
                "name": name,
                "price": price,
                "qty": item.qty,
            }
        )

    order_id = f"ord-{uuid4().hex[:8]}"
    total_amount = sum(i["price"] * i["qty"] for i in normalized_items)

    order = {
        "order_id": order_id,
        "table_id": payload.table_id,
        "items": normalized_items,
        "notes": payload.notes,
        "total_amount": total_amount,
        "status": "pending",
    }
    ORDERS[order_id] = order

    event = {"event": "order.created", "data": order}
    if producer:
        await producer.send_and_wait(TOPIC_CREATED, key=order_id, value=event)

    return order


@app.patch("/api/orders/{order_id}/status")
async def update_order_status(order_id: str, payload: UpdateOrderStatusRequest):
    order = ORDERS.get(order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")

    order["status"] = payload.status
    event = {
        "event": "order.status_changed",
        "data": {
            "order_id": order_id,
            "table_id": order["table_id"],
            "status": payload.status,
        },
    }
    if producer:
        await producer.send_and_wait(TOPIC_STATUS, key=order_id, value=event)

    return order