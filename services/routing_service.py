import json
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI
from pydantic import BaseModel, Field

from services.common import (
    ApiError,
    InMemoryBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
)


class Cargo(BaseModel):
    weightKg: float = Field(gt=0)
    volumeM3: float = Field(gt=0)
    type: Literal["GENERAL", "FRAGILE", "PERISHABLE", "HAZARDOUS"]


class RouteRequest(BaseModel):
    pickupAddress: str = Field(min_length=3)
    deliveryAddress: str = Field(min_length=3)
    cargo: Cargo


def calculate_quote(
    pickup_address: str, delivery_address: str, weight_kg: float
) -> dict[str, Any]:
    if pickup_address.strip().casefold() == delivery_address.strip().casefold():
        raise ApiError(400, "Invalid route", "Pickup and delivery addresses must differ.")

    # Deterministic local map-provider mock: address length stands in for distance.
    distance = max(25, abs(len(pickup_address) - len(delivery_address)) * 11 + 180)
    return {
        "distanceKm": float(distance),
        "estimatedDurationMin": int(distance * 1.4),
        "price": round(distance * 48 + weight_kg * 0.35, 2),
        "currency": "RUB",
    }


def create_app(db_path: Path, _broker: InMemoryBroker) -> FastAPI:
    app = FastAPI(title="routing-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
    with connect(db_path) as db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS route_quotes (
                cache_key TEXT PRIMARY KEY,
                result_json TEXT NOT NULL
            )"""
        )

    @app.post("/internal/v1/route/calculate")
    def calculate_route(request: RouteRequest):
        cache_key = json.dumps(
            request.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT result_json FROM route_quotes WHERE cache_key = ?",
                (cache_key,),
            ).fetchone()
            if row:
                return json.loads(row["result_json"])
            result = calculate_quote(
                request.pickupAddress,
                request.deliveryAddress,
                request.cargo.weightKg,
            )
            db.execute(
                "INSERT INTO route_quotes(cache_key, result_json) VALUES (?, ?)",
                (cache_key, json.dumps(result)),
            )
        return result

    return app
