import os
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="Entity Service")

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

MENU_ITEMS: dict[str, dict] = {
    "item-1": {
        "id": "item-1",
        "name": "Nasi Goreng Kampung",
        "price": 28000,
        "available": True,
    },
    "item-2": {
        "id": "item-2",
        "name": "Es Teh Manis",
        "price": 8000,
        "available": True,
    },
}

TABLES: dict[str, dict] = {
    "T-01": {"table_id": "T-01", "zone": "Main Hall", "seats": 4},
    "T-02": {"table_id": "T-02", "zone": "Patio", "seats": 2},
}


class MenuItemCreate(BaseModel):
    name: str
    price: int
    available: bool = True


class MenuItemPatch(BaseModel):
    name: str | None = None
    price: int | None = None
    available: bool | None = None


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "entity-service",
        "db_configured": bool(os.getenv("DATABASE_URL")),
    }


@app.get("/api/menu")
def list_menu():
    return {"items": list(MENU_ITEMS.values())}


@app.get("/api/menu/{item_id}")
def get_menu_item(item_id: str):
    item = MENU_ITEMS.get(item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Menu item not found")
    return item


@app.post("/api/menu", status_code=201)
def create_menu_item(payload: MenuItemCreate):
    item_id = f"item-{len(MENU_ITEMS) + 1}"
    new_item = {
        "id": item_id,
        "name": payload.name,
        "price": payload.price,
        "available": payload.available,
    }
    MENU_ITEMS[item_id] = new_item
    return new_item


@app.patch("/api/menu/{item_id}")
def patch_menu_item(item_id: str, payload: MenuItemPatch):
    item = MENU_ITEMS.get(item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Menu item not found")
    updates = payload.model_dump(exclude_none=True)
    item.update(updates)
    return item


@app.get("/api/tables/{table_id}")
def get_table(table_id: str):
    return TABLES.get(
        table_id,
        {"table_id": table_id, "zone": "General", "seats": 4},
    )