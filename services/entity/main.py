import os
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://app_user:app_password@postgres:5432/ordering_db",
)

pool: asyncpg.Pool | None = None


class MenuItemCreate(BaseModel):
    name: str
    price: int
    available: bool = True


class MenuItemPatch(BaseModel):
    name: str | None = None
    price: int | None = None
    available: bool | None = None


class TableCreate(BaseModel):
    table_id: str
    zone: str
    seats: int


class TablePatch(BaseModel):
    zone: str | None = None
    seats: int | None = None


async def init_db(db_pool: asyncpg.Pool) -> None:
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS menu_items (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                price INTEGER NOT NULL,
                available BOOLEAN NOT NULL DEFAULT TRUE
            );
            CREATE TABLE IF NOT EXISTS restaurant_tables (
                table_id TEXT PRIMARY KEY,
                zone TEXT NOT NULL,
                seats INTEGER NOT NULL
            );
            """
        )
        await conn.execute(
            """
            INSERT INTO menu_items (id, name, price, available)
            VALUES
                ('item-1', 'Nasi Goreng Kampung', 28000, TRUE),
                ('item-2', 'Es Teh Manis', 8000, TRUE)
            ON CONFLICT (id) DO NOTHING;
            """
        )
        await conn.execute(
            """
            INSERT INTO restaurant_tables (table_id, zone, seats)
            VALUES
                ('T-01', 'Main Hall', 4),
                ('T-02', 'Patio', 2)
            ON CONFLICT (table_id) DO NOTHING;
            """
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
    await init_db(pool)
    try:
        yield
    finally:
        if pool:
            await pool.close()


app = FastAPI(title="Entity Service", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",
        "http://localhost:3001",
        "http://localhost:3002",
        "https://localhost:3000",
        "https://localhost:3001",
        "https://localhost:3002",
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
            val = await conn.fetchval("SELECT 1")
            db_ok = val == 1
    return {
        "status": "ok" if db_ok else "degraded",
        "service": "entity-service",
        "db_connected": db_ok,
    }


# --- Menu CRUD ---

@app.get("/api/menu")
async def list_menu():
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, name, price, available FROM menu_items ORDER BY id"
        )
    return {"items": [dict(r) for r in rows]}


@app.get("/api/menu/{item_id}")
async def get_menu_item(item_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, name, price, available FROM menu_items WHERE id = $1",
            item_id,
        )
    if not row:
        raise HTTPException(status_code=404, detail="Menu item not found")
    return dict(row)


@app.post("/api/menu", status_code=201)
async def create_menu_item(payload: MenuItemCreate):
    async with pool.acquire() as conn:
        count = await conn.fetchval("SELECT COUNT(*) FROM menu_items")
        item_id = f"item-{count + 1}"
        while await conn.fetchval("SELECT 1 FROM menu_items WHERE id = $1", item_id):
            count += 1
            item_id = f"item-{count + 1}"

        row = await conn.fetchrow(
            """
            INSERT INTO menu_items (id, name, price, available)
            VALUES ($1, $2, $3, $4)
            RETURNING id, name, price, available
            """,
            item_id,
            payload.name,
            payload.price,
            payload.available,
        )
    return dict(row)


@app.patch("/api/menu/{item_id}")
async def patch_menu_item(item_id: str, payload: MenuItemPatch):
    updates = payload.model_dump(exclude_none=True)
    if not updates:
        return await get_menu_item(item_id)

    set_clauses = []
    values = []
    for idx, (col, val) in enumerate(updates.items(), start=1):
        set_clauses.append(f"{col} = ${idx}")
        values.append(val)
    values.append(item_id)

    query = f"""
        UPDATE menu_items
        SET {", ".join(set_clauses)}
        WHERE id = ${len(values)}
        RETURNING id, name, price, available
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(query, *values)
    if not row:
        raise HTTPException(status_code=404, detail="Menu item not found")
    return dict(row)


@app.delete("/api/menu/{item_id}", status_code=200)
async def delete_menu_item(item_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "DELETE FROM menu_items WHERE id = $1 RETURNING id, name, price, available",
            item_id,
        )
    if not row:
        raise HTTPException(status_code=404, detail="Menu item not found")
    return {"deleted": True, "item": dict(row)}


# --- Table CRUD ---

@app.get("/api/tables")
async def list_tables():
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_id, zone, seats FROM restaurant_tables ORDER BY table_id"
        )
    return {"tables": [dict(r) for r in rows]}


@app.get("/api/tables/{table_id}")
async def get_table(table_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT table_id, zone, seats FROM restaurant_tables WHERE table_id = $1",
            table_id,
        )
    if not row:
        raise HTTPException(status_code=404, detail="Table not found")
    return dict(row)


@app.post("/api/tables", status_code=201)
async def create_table(payload: TableCreate):
    async with pool.acquire() as conn:
        exists = await conn.fetchval(
            "SELECT 1 FROM restaurant_tables WHERE table_id = $1",
            payload.table_id,
        )
        if exists:
            raise HTTPException(status_code=409, detail="Table already exists")

        row = await conn.fetchrow(
            """
            INSERT INTO restaurant_tables (table_id, zone, seats)
            VALUES ($1, $2, $3)
            RETURNING table_id, zone, seats
            """,
            payload.table_id,
            payload.zone,
            payload.seats,
        )
    return dict(row)


@app.patch("/api/tables/{table_id}")
async def patch_table(table_id: str, payload: TablePatch):
    updates = payload.model_dump(exclude_none=True)
    if not updates:
        return await get_table(table_id)

    set_clauses = []
    values = []
    for idx, (col, val) in enumerate(updates.items(), start=1):
        set_clauses.append(f"{col} = ${idx}")
        values.append(val)
    values.append(table_id)

    query = f"""
        UPDATE restaurant_tables
        SET {", ".join(set_clauses)}
        WHERE table_id = ${len(values)}
        RETURNING table_id, zone, seats
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(query, *values)
    if not row:
        raise HTTPException(status_code=404, detail="Table not found")
    return dict(row)


@app.delete("/api/tables/{table_id}", status_code=200)
async def delete_table(table_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "DELETE FROM restaurant_tables WHERE table_id = $1 RETURNING table_id, zone, seats",
            table_id,
        )
    if not row:
        raise HTTPException(status_code=404, detail="Table not found")
    return {"deleted": True, "table": dict(row)}