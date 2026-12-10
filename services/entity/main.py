import os
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="Entity Service")

MENU_ITEMS = [
    {"id": "item-1", "name": "Nasi Goreng Kampung", "price": 28000, "available": True},
    {"id": "item-2", "name": "Es Teh Manis", "price": 8000, "available": True},
]

TABLES = {
    "T-01": {"table_id": "T-01", "zone": "Main Hall", "seats": 4},
    "T-02": {"table_id": "T-02", "zone": "Patio", "seats": 2},
}


class MenuItemCreate(BaseModel):
    name: str
    price: int
    available: bool = True


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "entity-service",
        "db_configured": bool(os.getenv("DATABASE_URL")),
    }


@app.get("/api/menu")
def get_menu():
    return {"items": MENU_ITEMS}


@app.post("/api/menu", status_code=201)
def create_menu_item(payload: MenuItemCreate):
    new_item = {
        "id": f"item-{len(MENU_ITEMS) + 1}",
        "name": payload.name,
        "price": payload.price,
        "available": payload.available,
    }
    MENU_ITEMS.append(new_item)
    return new_item


@app.get("/api/tables/{table_id}")
def get_table(table_id: str):
    return TABLES.get(table_id, {"table_id": table_id, "zone": "General", "seats": 4})