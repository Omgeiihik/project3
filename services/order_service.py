import json
import uuid
from pathlib import Path
from sqlite3 import Connection
from typing import Any, Literal

from fastapi import FastAPI, Header, Query
from pydantic import BaseModel, Field

from services.common import (
    ApiError,
    InMemoryBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    new_event,
    record_event_once,
    request_json,
    utc_now,
)


ORDER_STATUSES = {
    "NEW",
    "ROUTE_CALCULATED",
    "ASSIGNED",
    "IN_TRANSIT",
    "DELIVERED",
    "INVOICED",
    "PAID",
    "CLOSED",
    "CANCELLED",
    "PAYMENT_FAILED",
}
TRANSITIONS = {
    "NEW": {"ROUTE_CALCULATED", "CANCELLED"},
    "ROUTE_CALCULATED": {"ASSIGNED", "CANCELLED"},
    "ASSIGNED": {"IN_TRANSIT", "CANCELLED"},
    "IN_TRANSIT": {"DELIVERED"},
    "DELIVERED": {"INVOICED"},
    "INVOICED": {"PAID", "PAYMENT_FAILED"},
    "PAID": {"CLOSED"},
    "PAYMENT_FAILED": set(),
    "CANCELLED": set(),
    "CLOSED": set(),
}


class Cargo(BaseModel):
    weightKg: float = Field(gt=0)
    volumeM3: float = Field(gt=0)
    type: Literal["GENERAL", "FRAGILE", "PERISHABLE", "HAZARDOUS"]


class CreateOrderRequest(BaseModel):
    clientId: str
    pickupAddress: str = Field(min_length=3)
    deliveryAddress: str = Field(min_length=3)
    cargo: Cargo


class StatusRequest(BaseModel):
    status: str


def create_app(
    db_path: Path,
    broker: InMemoryBroker,
    routing_url: str,
    dispatch_url: str,
    document_url: str,
) -> FastAPI:
    app = FastAPI(title="order-service")
    install_error_handlers(app)
    install_internal_auth(app)
    with connect(db_path) as db:
        db.executescript(
            """CREATE TABLE IF NOT EXISTS orders (
                   id TEXT PRIMARY KEY, client_id TEXT NOT NULL,
                   pickup_address TEXT NOT NULL, delivery_address TEXT NOT NULL,
                   cargo_json TEXT NOT NULL, status TEXT NOT NULL,
                   created_at TEXT NOT NULL, route_json TEXT,
                   driver_id TEXT, vehicle_id TEXT, invoice_id TEXT,
                   idempotency_key TEXT NOT NULL UNIQUE, request_json TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS order_documents (
                   document_id TEXT PRIMARY KEY, order_id TEXT NOT NULL,
                   document_type TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS order_status_history (
                   id INTEGER PRIMARY KEY AUTOINCREMENT, order_id TEXT NOT NULL,
                   old_status TEXT, new_status TEXT NOT NULL, changed_at TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS processed_events (
                   event_id TEXT PRIMARY KEY
               );"""
        )

    def get_order(order_id: str) -> dict[str, Any]:
        with connect(db_path) as db:
            row = db.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            if row is None:
                raise ApiError(404, "Order not found", f"Order {order_id} does not exist.")
            documents = db.execute(
                "SELECT document_id, document_type FROM order_documents WHERE order_id = ?",
                (order_id,),
            ).fetchall()
        result: dict[str, Any] = {
            "id": row["id"],
            "status": row["status"],
            "createdAt": row["created_at"],
            "documents": [
                {"documentId": item["document_id"], "type": item["document_type"]}
                for item in documents
            ],
        }
        if row["route_json"]:
            result["route"] = json.loads(row["route_json"])
        if row["driver_id"]:
            result["assignedDriverId"] = row["driver_id"]
        if row["vehicle_id"]:
            result["assignedVehicleId"] = row["vehicle_id"]
        if row["invoice_id"]:
            result["invoiceId"] = row["invoice_id"]
        return result

    def publish_status(order_id: str, old_status: str | None, new_status: str) -> None:
        with connect(db_path) as db:
            row = db.execute(
                "SELECT client_id FROM orders WHERE id = ?", (order_id,)
            ).fetchone()
        broker.publish(
            new_event(
                "order.status.changed",
                {
                    "orderId": order_id,
                    "clientId": row["client_id"],
                    "oldStatus": old_status,
                    "newStatus": new_status,
                },
            )
        )

    def transition_in_db(
        db: Connection, order_id: str, next_status: str
    ) -> str | None:
        if next_status not in ORDER_STATUSES:
            raise ApiError(400, "Invalid order status", f"Unsupported status {next_status}.")
        row = db.execute(
            "SELECT status FROM orders WHERE id = ?", (order_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "Order not found", f"Order {order_id} does not exist.")
        old_status = row["status"]
        if old_status == next_status:
            return None
        if next_status not in TRANSITIONS[old_status]:
            raise ApiError(
                409,
                "Invalid order transition",
                f"Cannot move an order from {old_status} to {next_status}.",
            )
        db.execute("UPDATE orders SET status = ? WHERE id = ?", (next_status, order_id))
        db.execute(
            """INSERT INTO order_status_history
               (order_id, old_status, new_status, changed_at)
               VALUES (?, ?, ?, ?)""",
            (order_id, old_status, next_status, utc_now()),
        )
        return old_status

    def set_status(order_id: str, next_status: str) -> None:
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            old_status = transition_in_db(db, order_id, next_status)
        if old_status is not None:
            publish_status(order_id, old_status, next_status)

    def handle_delivery_completed(event: dict[str, Any]) -> None:
        order_id = event["payload"]["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            old_status = transition_in_db(db, order_id, "DELIVERED")
        if old_status is not None:
            publish_status(order_id, old_status, "DELIVERED")

    def handle_invoice_created(event: dict[str, Any]) -> None:
        payload = event["payload"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            db.execute(
                "UPDATE orders SET invoice_id = ? WHERE id = ?",
                (payload["invoiceId"], payload["orderId"]),
            )
            old_status = transition_in_db(db, payload["orderId"], "INVOICED")
        if old_status is not None:
            publish_status(payload["orderId"], old_status, "INVOICED")

    def handle_payment_received(event: dict[str, Any]) -> None:
        order_id = event["payload"]["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            old_status = transition_in_db(db, order_id, "PAID")
            close_old_status = transition_in_db(db, order_id, "CLOSED")
        if old_status is not None:
            publish_status(order_id, old_status, "PAID")
        if close_old_status is not None:
            publish_status(order_id, close_old_status, "CLOSED")

    def handle_payment_failed(event: dict[str, Any]) -> None:
        order_id = event["payload"]["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            old_status = transition_in_db(db, order_id, "PAYMENT_FAILED")
        if old_status is not None:
            publish_status(order_id, old_status, "PAYMENT_FAILED")

    broker.subscribe("delivery.completed", handle_delivery_completed)
    broker.subscribe("invoice.created", handle_invoice_created)
    broker.subscribe("payment.received", handle_payment_received)
    broker.subscribe("payment.failed", handle_payment_failed)

    @app.post("/api/v1/orders", status_code=201)
    def create_order(
        request: CreateOrderRequest,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ):
        try:
            key = str(uuid.UUID(idempotency_key))
            client_id = str(uuid.UUID(request.clientId))
        except ValueError as exc:
            raise ApiError(
                400,
                "Invalid UUID",
                "Idempotency-Key and clientId must be valid UUIDs.",
            ) from exc
        request_body = request.model_dump(mode="json")
        request_json = json.dumps(request_body, sort_keys=True, separators=(",", ":"))
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            previous = db.execute(
                "SELECT id, request_json, status FROM orders WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if previous:
                if previous["request_json"] != request_json:
                    raise ApiError(
                        409,
                        "Idempotency key conflict",
                        "The key was already used with a different order request.",
                    )
                if previous["status"] == "CANCELLED":
                    raise ApiError(
                        503,
                        "Order saga failed",
                        "The original request was compensated; use a new Idempotency-Key to retry.",
                    )
                document_count = db.execute(
                    "SELECT COUNT(*) AS count FROM order_documents WHERE order_id = ?",
                    (previous["id"],),
                ).fetchone()["count"]
                if previous["status"] != "ASSIGNED" or document_count != 2:
                    raise ApiError(
                        409,
                        "Order creation in progress",
                        "The original saga has not completed; retry with the same key shortly.",
                    )
                return get_order(previous["id"])
            order_id = str(uuid.uuid4())
            created_at = utc_now()
            db.execute(
                """INSERT INTO orders
                   (id, client_id, pickup_address, delivery_address, cargo_json,
                    status, created_at, idempotency_key, request_json)
                   VALUES (?, ?, ?, ?, ?, 'NEW', ?, ?, ?)""",
                (
                    order_id,
                    client_id,
                    request.pickupAddress,
                    request.deliveryAddress,
                    json.dumps(request.cargo.model_dump()),
                    created_at,
                    key,
                    request_json,
                ),
            )
            db.execute(
                """INSERT INTO order_status_history
                   (order_id, old_status, new_status, changed_at)
                   VALUES (?, NULL, 'NEW', ?)""",
                (order_id, created_at),
            )
        publish_status(order_id, None, "NEW")

        assigned = False
        try:
            route = request_json_call(
                routing_url,
                "/internal/v1/route/calculate",
                {
                    "pickupAddress": request.pickupAddress,
                    "deliveryAddress": request.deliveryAddress,
                    "cargo": request.cargo.model_dump(),
                },
            )
            with connect(db_path) as db:
                db.execute(
                    "UPDATE orders SET route_json = ? WHERE id = ?",
                    (json.dumps(route), order_id),
                )
            set_status(order_id, "ROUTE_CALCULATED")

            assignment = request_json_call(
                dispatch_url,
                "/internal/v1/dispatch/assign",
                {"orderId": order_id, "requiredCapacityKg": request.cargo.weightKg},
            )
            assigned = True
            with connect(db_path) as db:
                db.execute(
                    "UPDATE orders SET driver_id = ?, vehicle_id = ? WHERE id = ?",
                    (assignment["driverId"], assignment["vehicleId"], order_id),
                )
            set_status(order_id, "ASSIGNED")

            for document_type in ("TRANSPORT_WAYBILL", "DRIVER_LOG"):
                document = request_json_call(
                    document_url,
                    "/internal/v1/documents/generate",
                    {"orderId": order_id, "documentType": document_type},
                )
                with connect(db_path) as db:
                    db.execute(
                        """INSERT OR IGNORE INTO order_documents
                           (document_id, order_id, document_type) VALUES (?, ?, ?)""",
                        (document["documentId"], order_id, document_type),
                    )
            return get_order(order_id)
        except ApiError as exc:
            compensation_errors = []
            if assigned:
                try:
                    request_json_call(
                        dispatch_url,
                        f"/internal/v1/dispatch/assign/{order_id}",
                        method="DELETE",
                    )
                except ApiError as compensation_error:
                    compensation_errors.append(
                        f"assignment release failed: {compensation_error.detail}"
                    )
            try:
                request_json_call(
                    document_url,
                    f"/internal/v1/documents/order/{order_id}",
                    method="DELETE",
                )
            except ApiError as compensation_error:
                compensation_errors.append(
                    f"document cleanup failed: {compensation_error.detail}"
                )
            set_status(order_id, "CANCELLED")
            detail = f"Order saga failed: {exc.detail}"
            if compensation_errors:
                detail += "; compensation errors: " + "; ".join(compensation_errors)
            raise ApiError(503, "Order saga failed", detail) from exc

    @app.get("/api/v1/orders")
    def list_orders(page: int = Query(default=0, ge=0), size: int = Query(default=20, ge=1, le=100)):
        with connect(db_path) as db:
            total = db.execute("SELECT COUNT(*) AS count FROM orders").fetchone()["count"]
            order_ids = db.execute(
                "SELECT id FROM orders ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (size, page * size),
            ).fetchall()
        return {"content": [get_order(row["id"]) for row in order_ids], "totalElements": total}

    @app.get("/api/v1/orders/{order_id}")
    def read_order(order_id: str):
        return get_order(order_id)

    @app.get("/internal/v1/orders/{order_id}")
    def read_order_internal(order_id: str):
        return get_order(order_id)

    @app.patch("/internal/v1/orders/{order_id}/status")
    def patch_order_status(order_id: str, request: StatusRequest):
        set_status(order_id, request.status)
        return get_order(order_id)

    return app


def request_json_call(
    base_url: str,
    path: str,
    payload: dict[str, Any] | None = None,
    method: str = "POST",
) -> Any:
    return request_json(base_url, method, path, payload)[1]
