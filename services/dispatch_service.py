import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query
from pydantic import BaseModel, Field

from services.common import (
    ApiError,
    EventBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
    record_event_once,
    utc_now,
)


SEED_RESOURCES = (
    ("11111111-1111-4111-8111-111111111111", "DRV-001", "22222222-2222-4222-8222-222222222221", "A123BC", 5000, "BOX_TRUCK"),
    ("11111111-1111-4111-8111-111111111112", "DRV-002", "22222222-2222-4222-8222-222222222222", "B456DE", 12000, "SEMI_TRUCK"),
)


class AssignmentRequest(BaseModel):
    orderId: str
    requiredCapacityKg: float = Field(gt=0)


def create_app(db_path: Path, broker: EventBroker) -> FastAPI:
    app = FastAPI(title="dispatch-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
    with connect(db_path) as db:
        db.executescript(
            """CREATE TABLE IF NOT EXISTS drivers (
                   id TEXT PRIMARY KEY, name TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS vehicles (
                   id TEXT PRIMARY KEY, plate_number TEXT NOT NULL,
                   capacity_kg REAL NOT NULL, vehicle_type TEXT NOT NULL,
                   driver_id TEXT NOT NULL REFERENCES drivers(id)
               );
               CREATE TABLE IF NOT EXISTS assignments (
                   id TEXT PRIMARY KEY, order_id TEXT NOT NULL UNIQUE,
                   driver_id TEXT NOT NULL REFERENCES drivers(id),
                   vehicle_id TEXT NOT NULL REFERENCES vehicles(id),
                   assigned_at TEXT NOT NULL
               );"""
        )
        for driver_id, name, vehicle_id, plate, capacity, vehicle_type in SEED_RESOURCES:
            db.execute(
                "INSERT OR IGNORE INTO drivers(id, name) VALUES (?, ?)",
                (driver_id, name),
            )
            db.execute(
                """INSERT OR IGNORE INTO vehicles
                   (id, plate_number, capacity_kg, vehicle_type, driver_id)
                   VALUES (?, ?, ?, ?, ?)""",
                (vehicle_id, plate, capacity, vehicle_type, driver_id),
            )
        db.execute(
            """CREATE TABLE IF NOT EXISTS processed_events (
                event_id TEXT PRIMARY KEY
            )"""
        )

    def release_delivered_order(event: dict[str, Any]) -> None:
        order_id = event["payload"]["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            db.execute("DELETE FROM assignments WHERE order_id = ?", (order_id,))

    broker.subscribe(
        "delivery.completed", release_delivered_order, "dispatch-service"
    )

    @app.get("/internal/v1/dispatch/available")
    def available_vehicles(minCapacityKg: float = Query(default=0, ge=0)):
        with connect(db_path) as db:
            rows = db.execute(
                """SELECT v.id, v.plate_number, v.capacity_kg, v.vehicle_type
                   FROM vehicles v
                   WHERE v.capacity_kg >= ?
                     AND NOT EXISTS (
                         SELECT 1 FROM assignments a WHERE a.vehicle_id = v.id
                     )
                   ORDER BY v.capacity_kg""",
                (minCapacityKg,),
            ).fetchall()
        return [
            {
                "id": row["id"],
                "plateNumber": row["plate_number"],
                "capacityKg": row["capacity_kg"],
                "vehicleType": row["vehicle_type"],
            }
            for row in rows
        ]

    @app.post("/internal/v1/dispatch/assign")
    def assign(request: AssignmentRequest):
        try:
            order_id = str(uuid.UUID(request.orderId))
        except ValueError as exc:
            raise ApiError(400, "Invalid order ID", "orderId must be a UUID.") from exc

        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                """SELECT a.id, a.driver_id, a.vehicle_id, a.assigned_at
                   FROM assignments a WHERE a.order_id = ?""",
                (order_id,),
            ).fetchone()
            if existing:
                return _assignment(existing)
            resource = db.execute(
                """SELECT v.id AS vehicle_id, v.driver_id
                   FROM vehicles v
                   WHERE v.capacity_kg >= ?
                     AND NOT EXISTS (
                         SELECT 1 FROM assignments a WHERE a.vehicle_id = v.id
                     )
                   ORDER BY v.capacity_kg LIMIT 1""",
                (request.requiredCapacityKg,),
            ).fetchone()
            if resource is None:
                raise ApiError(409, "No resources available", "No free vehicle has enough capacity.")
            assignment_id = str(uuid.uuid4())
            assigned_at = utc_now()
            db.execute(
                """INSERT INTO assignments
                   (id, order_id, driver_id, vehicle_id, assigned_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    assignment_id,
                    order_id,
                    resource["driver_id"],
                    resource["vehicle_id"],
                    assigned_at,
                ),
            )
            return {
                "assignmentId": assignment_id,
                "driverId": resource["driver_id"],
                "vehicleId": resource["vehicle_id"],
                "assignedAt": assigned_at,
            }

    @app.delete("/internal/v1/dispatch/assign/{order_id}")
    def release_assignment(order_id: str):
        with connect(db_path) as db:
            db.execute("DELETE FROM assignments WHERE order_id = ?", (order_id,))
        return {"orderId": order_id, "released": True}

    return app


def _assignment(row: Any) -> dict[str, Any]:
    return {
        "assignmentId": row["id"],
        "driverId": row["driver_id"],
        "vehicleId": row["vehicle_id"],
        "assignedAt": row["assigned_at"],
    }
