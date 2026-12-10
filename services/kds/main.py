import asyncio
import json
import os
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer
import asyncpg
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://app_user:app_password@postgres:5432/ordering_db",
)
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda-0:9092")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "kds-consumer-group")
TOPIC_CREATED = os.getenv("KAFKA_TOPIC_ORDERS_CREATED", "orders.created")
TOPIC_STATUS = os.getenv("KAFKA_TOPIC_ORDERS_STATUS", "orders.status-changed")

pool: asyncpg.Pool | None = None
active_sockets: set[WebSocket] = set()


def row_to_kds_order(row: asyncpg.Record) -> dict:
    items_raw = row["items"]
    items = json.loads(items_raw) if isinstance(items_raw, str) else items_raw
    return {
        "order_id": row["order_id"],
        "table_id": row["table_id"],
        "items": items or [],
        "notes": row["notes"],
        "total_amount": row["total_amount"],
        "status": row["status"],
    }


def row_to_event(row: asyncpg.Record) -> dict:
    payload_raw = row["payload"]
    payload = json.loads(payload_raw) if isinstance(payload_raw, str) else payload_raw
    return {
        "topic": row["topic"],
        "key": row["event_key"],
        "payload": payload,
    }


async def init_db(db_pool: asyncpg.Pool) -> None:
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS kds_orders (
                order_id TEXT PRIMARY KEY,
                table_id TEXT,
                items JSONB DEFAULT '[]'::jsonb,
                notes TEXT,
                total_amount INTEGER DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS kds_events (
                id BIGSERIAL PRIMARY KEY,
                topic TEXT NOT NULL,
                event_key TEXT,
                payload JSONB NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )


async def persist_and_broadcast(wrapped_message: dict) -> None:
    payload = wrapped_message.get("payload") or {}
    event_type = payload.get("event")
    data = payload.get("data") or {}
    order_id = data.get("order_id")

    if pool:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO kds_events (topic, event_key, payload)
                VALUES ($1, $2, $3::jsonb)
                """,
                wrapped_message.get("topic", ""),
                wrapped_message.get("key"),
                json.dumps(payload),
            )
            if order_id:
                if event_type == "order.created":
                    await conn.execute(
                        """
                        INSERT INTO kds_orders (order_id, table_id, items, notes, total_amount, status, updated_at)
                        VALUES ($1, $2, $3::jsonb, $4, $5, $6, NOW())
                        ON CONFLICT (order_id) DO UPDATE SET
                            table_id = EXCLUDED.table_id,
                            items = EXCLUDED.items,
                            notes = EXCLUDED.notes,
                            total_amount = EXCLUDED.total_amount,
                            status = EXCLUDED.status,
                            updated_at = NOW()
                        """,
                        order_id,
                        data.get("table_id"),
                        json.dumps(data.get("items") or []),
                        data.get("notes"),
                        data.get("total_amount", 0),
                        data.get("status", "pending"),
                    )
                elif event_type == "order.status_changed":
                    await conn.execute(
                        """
                        INSERT INTO kds_orders (order_id, table_id, status, updated_at)
                        VALUES ($1, $2, $3, NOW())
                        ON CONFLICT (order_id) DO UPDATE SET
                            status = EXCLUDED.status,
                            table_id = COALESCE(EXCLUDED.table_id, kds_orders.table_id),
                            updated_at = NOW()
                        """,
                        order_id,
                        data.get("table_id"),
                        data.get("status", "pending"),
                    )

    stale: list[WebSocket] = []
    for ws in list(active_sockets):
        try:
            await ws.send_json(wrapped_message)
        except Exception:
            stale.append(ws)

    for ws in stale:
        active_sockets.discard(ws)


async def consume_kafka_events() -> None:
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
            await persist_and_broadcast(wrapped)
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
    await init_db(pool)
    consumer_task = asyncio.create_task(consume_kafka_events())
    try:
        yield
    finally:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
        if pool:
            await pool.close()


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
async def health():
    db_ok = False
    tracked = 0
    if pool:
        async with pool.acquire() as conn:
            db_ok = (await conn.fetchval("SELECT 1")) == 1
            tracked = await conn.fetchval("SELECT COUNT(*) FROM kds_orders")
    return {
        "status": "ok" if db_ok else "degraded",
        "service": "kds-service",
        "db_connected": db_ok,
        "consumer_group": CONSUMER_GROUP,
        "connected_kds_clients": len(active_sockets),
        "tracked_orders": tracked,
    }


@app.get("/api/kds/orders")
async def get_kds_orders():
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM kds_orders ORDER BY updated_at DESC")
    return {"orders": [row_to_kds_order(r) for r in rows]}


@app.get("/api/kds/events")
async def get_recent_events():
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT topic, event_key, payload FROM kds_events ORDER BY id DESC LIMIT 100"
        )
    events = [row_to_event(r) for r in reversed(rows)]
    return {"events": events}


@app.websocket("/ws/kds")
async def kds_websocket(websocket: WebSocket):
    await websocket.accept()
    active_sockets.add(websocket)
    try:
        orders = []
        events = []
        if pool:
            async with pool.acquire() as conn:
                order_rows = await conn.fetch(
                    "SELECT * FROM kds_orders ORDER BY updated_at DESC"
                )
                event_rows = await conn.fetch(
                    "SELECT topic, event_key, payload FROM kds_events ORDER BY id DESC LIMIT 100"
                )
            orders = [row_to_kds_order(r) for r in order_rows]
            events = [row_to_event(r) for r in reversed(event_rows)]

        await websocket.send_json(
            {
                "type": "snapshot",
                "orders": orders,
                "events": events,
            }
        )
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        active_sockets.discard(websocket)