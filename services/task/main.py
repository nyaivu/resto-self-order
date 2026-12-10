import asyncio
import json
import os
from contextlib import asynccontextmanager
from typing import Literal
from uuid import uuid4

from aiokafka import AIOKafkaProducer
import asyncpg
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import httpx
from pydantic import BaseModel

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://app_user:app_password@postgres:5432/ordering_db",
)
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda-0:9092")
TOPIC_CREATED = os.getenv("KAFKA_TOPIC_ORDERS_CREATED", "orders.created")
TOPIC_STATUS = os.getenv("KAFKA_TOPIC_ORDERS_STATUS", "orders.status-changed")
ENTITY_SERVICE_URL = os.getenv("ENTITY_SERVICE_URL", "http://entity-service:8081")

pool: asyncpg.Pool | None = None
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


def row_to_order(row: asyncpg.Record) -> dict:
    items_raw = row["items"]
    items = json.loads(items_raw) if isinstance(items_raw, str) else items_raw
    return {
        "order_id": row["order_id"],
        "table_id": row["table_id"],
        "items": items,
        "notes": row["notes"],
        "total_amount": row["total_amount"],
        "status": row["status"],
    }


async def init_db(db_pool: asyncpg.Pool) -> None:
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                table_id TEXT NOT NULL,
                items JSONB NOT NULL,
                notes TEXT,
                total_amount INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )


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
    global pool, producer, http_client
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
    await init_db(pool)
    http_client = httpx.AsyncClient(http2=True)
    producer = await get_producer_with_retry()
    try:
        yield
    finally:
        if producer:
            await producer.stop()
        if http_client:
            await http_client.aclose()
        if pool:
            await pool.close()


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
async def health():
    db_ok = False
    if pool:
        async with pool.acquire() as conn:
            db_ok = (await conn.fetchval("SELECT 1")) == 1
    return {
        "status": "ok" if db_ok else "degraded",
        "service": "task-service",
        "db_connected": db_ok,
        "kafka_brokers": KAFKA_BROKERS,
    }


@app.get("/api/orders")
async def list_orders(table_id: str | None = None):
    async with pool.acquire() as conn:
        if table_id:
            rows = await conn.fetch(
                "SELECT * FROM orders WHERE table_id = $1 ORDER BY created_at DESC",
                table_id,
            )
        else:
            rows = await conn.fetch("SELECT * FROM orders ORDER BY created_at DESC")
    return {"orders": [row_to_order(r) for r in rows]}


@app.get("/api/orders/{order_id}")
async def get_order(order_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM orders WHERE order_id = $1", order_id)
    if not row:
        raise HTTPException(status_code=404, detail="Order not found")
    return row_to_order(row)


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

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO orders (order_id, table_id, items, notes, total_amount, status)
            VALUES ($1, $2, $3::jsonb, $4, $5, 'pending')
            RETURNING *
            """,
            order_id,
            payload.table_id,
            json.dumps(normalized_items),
            payload.notes,
            total_amount,
        )

    order = row_to_order(row)
    event = {"event": "order.created", "data": order}
    if producer:
        await producer.send_and_wait(TOPIC_CREATED, key=order_id, value=event)

    return order


@app.patch("/api/orders/{order_id}/status")
async def update_order_status(order_id: str, payload: UpdateOrderStatusRequest):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE orders
            SET status = $1, updated_at = NOW()
            WHERE order_id = $2
            RETURNING *
            """,
            payload.status,
            order_id,
        )
    if not row:
        raise HTTPException(status_code=404, detail="Order not found")

    order = row_to_order(row)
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