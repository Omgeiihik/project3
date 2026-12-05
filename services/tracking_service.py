import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Response
from pydantic import BaseModel, Field

from services.common import (
    ApiError,
    EventOutbox,
    EventBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
    new_event,
    record_event_once,
    request_json,
    utc_now,
)


class LocationRequest(BaseModel):
    orderId: str
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    timestamp: datetime


def create_app(
    db_path: Path, broker: EventBroker, order_url: str
) -> FastAPI:
    app = FastAPI(title="tracking-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
    with connect(db_path) as db:
        db.executescript(
            """CREATE TABLE IF NOT EXISTS tracking_points (
                   id INTEGER PRIMARY KEY AUTOINCREMENT, order_id TEXT NOT NULL,
                   latitude REAL NOT NULL, longitude REAL NOT NULL,
                   timestamp TEXT NOT NULL, status TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS shipments (
                   order_id TEXT PRIMARY KEY, status TEXT NOT NULL,
                   completed_at TEXT, completion_event_id TEXT
               );
               CREATE TABLE IF NOT EXISTS processed_events (
                   event_id TEXT PRIMARY KEY
               );"""
        )

    outbox = EventOutbox(db_path, broker)
    app.add_event_handler("startup", outbox.start)
    app.add_event_handler("shutdown", outbox.stop)

    def handle_order_status(event: dict[str, Any]) -> None:
        payload = event["payload"]
        ranks = {
            "NEW": 0,
            "ROUTE_CALCULATED": 1,
            "ASSIGNED": 2,
            "IN_TRANSIT": 3,
            "DELIVERED": 4,
            "INVOICED": 5,
            "PAID": 6,
            "CLOSED": 7,
        }
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            current = db.execute(
                "SELECT status FROM shipments WHERE order_id = ?",
                (payload["orderId"],),
            ).fetchone()
            next_status = payload["newStatus"]
            if (
                current
                and ranks.get(current["status"], -1) > ranks.get(next_status, -1)
            ):
                return
            db.execute(
                """INSERT INTO shipments(order_id, status) VALUES (?, ?)
                   ON CONFLICT(order_id) DO UPDATE SET status = excluded.status""",
                (payload["orderId"], next_status),
            )

    broker.subscribe(
        "order.status.changed", handle_order_status, "tracking-service"
    )

    @app.post("/internal/v1/tracking/location", status_code=202)
    def accept_location(request: LocationRequest):
        try:
            order_id = str(uuid.UUID(request.orderId))
        except ValueError as exc:
            raise ApiError(400, "Invalid order ID", "orderId must be a UUID.") from exc
        order = request_json(
            order_url, "GET", f"/internal/v1/orders/{order_id}"
        )[1]
        if request.timestamp.tzinfo is None:
            raise ApiError(
                400,
                "Invalid timestamp",
                "timestamp must include a UTC offset.",
            )
        if order["status"] != "IN_TRANSIT":
            raise ApiError(
                409,
                "Shipment is not in transit",
                "Location updates are accepted only while the order is IN_TRANSIT.",
            )
        with connect(db_path) as db:
            db.execute(
                """INSERT INTO tracking_points
                   (order_id, latitude, longitude, timestamp, status)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    order_id,
                    request.latitude,
                    request.longitude,
                    request.timestamp.isoformat().replace("+00:00", "Z"),
                    order["status"],
                ),
            )
        return Response(status_code=202)

    @app.post("/internal/v1/tracking/{order_id}/start")
    def start_shipment(order_id: str):
        try:
            normalized_id = str(uuid.UUID(order_id))
        except ValueError as exc:
            raise ApiError(400, "Invalid order ID", "orderId must be a UUID.") from exc
        request_json(
            order_url,
            "PATCH",
            f"/internal/v1/orders/{normalized_id}/status",
            {"status": "IN_TRANSIT"},
        )
        with connect(db_path) as db:
            db.execute(
                """INSERT INTO shipments(order_id, status) VALUES (?, 'IN_TRANSIT')
                   ON CONFLICT(order_id) DO UPDATE SET status = 'IN_TRANSIT'""",
                (normalized_id,),
            )
        return {"orderId": normalized_id, "status": "IN_TRANSIT"}

    @app.post("/internal/v1/tracking/{order_id}/complete", status_code=202)
    def complete_shipment(order_id: str):
        try:
            normalized_id = str(uuid.UUID(order_id))
        except ValueError as exc:
            raise ApiError(400, "Invalid order ID", "orderId must be a UUID.") from exc
        completed_at = utc_now()
        replay_event_id: str | None = None
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                """SELECT status, completion_event_id FROM shipments
                   WHERE order_id = ?""",
                (normalized_id,),
            ).fetchone()
            if row and row["completion_event_id"]:
                replay_event_id = row["completion_event_id"]
            else:
                if row is None or row["status"] != "IN_TRANSIT":
                    raise ApiError(
                        409,
                        "Invalid shipment state",
                        "Only an IN_TRANSIT shipment can be completed.",
                    )
                db.execute(
                    """UPDATE shipments SET status = 'DELIVERED', completed_at = ?
                       WHERE order_id = ?""",
                    (completed_at, normalized_id),
                )
                event = new_event(
                    "delivery.completed",
                    {
                        "orderId": normalized_id,
                        "completedAt": completed_at,
                        "actualRoute": [],
                    },
                )
                db.execute(
                    "UPDATE shipments SET completion_event_id = ? WHERE order_id = ?",
                    (event["eventId"], normalized_id),
                )
                # Status change, event id and outbox row commit together.
                outbox.enqueue(db, event)
        if replay_event_id:
            # A repeated completion must re-deliver the stored event so a
            # message can be re-published with the same eventId.
            outbox.republish(replay_event_id)
        return Response(status_code=202)

    @app.get("/api/v1/tracking/{order_id}")
    def get_tracking(order_id: str):
        with connect(db_path) as db:
            rows = db.execute(
                """SELECT latitude, longitude, timestamp, status
                   FROM tracking_points WHERE order_id = ? ORDER BY id""",
                (order_id,),
            ).fetchall()
        points = [
            {
                "latitude": row["latitude"],
                "longitude": row["longitude"],
                "timestamp": row["timestamp"],
                "status": row["status"],
            }
            for row in rows
        ]
        return points

    return app
