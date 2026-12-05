import json
import threading
import uuid
from pathlib import Path
from sqlite3 import Connection
from typing import Any, Literal

from fastapi import FastAPI, Header, Query
from pydantic import BaseModel, Field

from services.common import (
    ApiError,
    EventOutbox,
    EventBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
    logger,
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


_order_locks: dict[str, threading.Lock] = {}
_order_locks_guard = threading.Lock()


def order_lock(order_id: str) -> threading.Lock:
    """Serialize saga execution for a single order across request threads."""
    with _order_locks_guard:
        return _order_locks.setdefault(order_id, threading.Lock())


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
    broker: EventBroker,
    routing_url: str,
    dispatch_url: str,
    document_url: str,
) -> FastAPI:
    app = FastAPI(title="order-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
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
               );
               CREATE TABLE IF NOT EXISTS pending_compensations (
                   order_id TEXT PRIMARY KEY, created_at TEXT NOT NULL,
                   attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT
               );"""
        )

    outbox = EventOutbox(db_path, broker)
    app.add_event_handler("startup", outbox.start)
    app.add_event_handler("shutdown", outbox.stop)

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

    def enqueue_status_event(
        db: Connection,
        order_id: str,
        client_id: str,
        old_status: str | None,
        new_status: str,
    ) -> None:
        outbox.enqueue(
            db,
            new_event(
                "order.status.changed",
                {
                    "orderId": order_id,
                    "clientId": client_id,
                    "oldStatus": old_status,
                    "newStatus": new_status,
                },
            ),
        )

    def transition_in_db(db: Connection, order_id: str, next_status: str) -> None:
        if next_status not in ORDER_STATUSES:
            raise ApiError(400, "Invalid order status", f"Unsupported status {next_status}.")
        row = db.execute(
            "SELECT status, client_id FROM orders WHERE id = ?", (order_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "Order not found", f"Order {order_id} does not exist.")
        old_status = row["status"]
        if old_status == next_status:
            return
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
        enqueue_status_event(
            db, order_id, row["client_id"], old_status, next_status
        )

    def set_status(order_id: str, next_status: str) -> None:
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            transition_in_db(db, order_id, next_status)

    def order_document_types(order_id: str) -> set[str]:
        with connect(db_path) as db:
            rows = db.execute(
                "SELECT document_type FROM order_documents WHERE order_id = ?",
                (order_id,),
            ).fetchall()
        return {row["document_type"] for row in rows}

    def compensate(order_id: str) -> list[str]:
        """Idempotently release saga resources. Safe to call repeatedly."""
        errors: list[str] = []
        try:
            request_json_call(
                dispatch_url,
                f"/internal/v1/dispatch/assign/{order_id}",
                method="DELETE",
            )
        except ApiError as exc:
            errors.append(f"assignment release failed: {exc.detail}")
        try:
            request_json_call(
                document_url,
                f"/internal/v1/documents/order/{order_id}",
                method="DELETE",
            )
        except ApiError as exc:
            errors.append(f"document cleanup failed: {exc.detail}")
        return errors

    def record_pending_compensation(order_id: str, errors: list[str]) -> None:
        """Persist a failed compensation so a background worker retries it."""
        with connect(db_path) as db:
            db.execute(
                """INSERT INTO pending_compensations
                   (order_id, created_at, attempts, last_error)
                   VALUES (?, ?, 1, ?)
                   ON CONFLICT(order_id) DO UPDATE SET
                       attempts = attempts + 1,
                       last_error = excluded.last_error""",
                (order_id, utc_now(), "; ".join(errors)),
            )

    def clear_pending_compensation(order_id: str) -> None:
        with connect(db_path) as db:
            db.execute(
                "DELETE FROM pending_compensations WHERE order_id = ?", (order_id,)
            )

    def retry_pending_compensations() -> None:
        with connect(db_path) as db:
            order_ids = [
                row["order_id"]
                for row in db.execute(
                    "SELECT order_id FROM pending_compensations ORDER BY created_at"
                ).fetchall()
            ]
        for pending_order_id in order_ids:
            errors = compensate(pending_order_id)
            if errors:
                record_pending_compensation(pending_order_id, errors)
                logger.warning(
                    "Compensation for order %s still failing: %s",
                    pending_order_id,
                    "; ".join(errors),
                )
            else:
                clear_pending_compensation(pending_order_id)
                logger.info(
                    "Deferred compensation for order %s completed", pending_order_id
                )

    compensation_stop = threading.Event()
    compensation_thread: threading.Thread | None = None

    def start_compensation_worker() -> None:
        nonlocal compensation_thread
        if compensation_thread and compensation_thread.is_alive():
            return
        compensation_stop.clear()
        compensation_thread = threading.Thread(
            target=compensation_loop, name="order-compensation", daemon=True
        )
        compensation_thread.start()

    def stop_compensation_worker() -> None:
        compensation_stop.set()
        if compensation_thread:
            compensation_thread.join(timeout=3)

    def compensation_loop() -> None:
        while not compensation_stop.is_set():
            try:
                retry_pending_compensations()
            except Exception:
                logger.exception("Deferred compensation retry failed")
            compensation_stop.wait(0.5)

    app.add_event_handler("startup", start_compensation_worker)
    app.add_event_handler("shutdown", stop_compensation_worker)

    def run_creation_saga(
        order_id: str, request: CreateOrderRequest
    ) -> dict[str, Any]:
        """Continue the creation saga from persisted state.

        Every downstream operation is idempotent (routing cache, dispatch
        assignment by orderId, documents unique per order/type), so the same
        function is used for a fresh order and for resuming a crashed one.
        """
        try:
            status = get_order(order_id)["status"]
            if status == "CANCELLED":
                compensation_errors = compensate(order_id)
                detail = (
                    "The original request was compensated; "
                    "use a new Idempotency-Key to retry."
                )
                if compensation_errors:
                    detail += "; compensation retry errors: " + "; ".join(
                        compensation_errors
                    )
                raise ApiError(503, "Order saga failed", detail)
            if status == "NEW":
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
                status = "ROUTE_CALCULATED"
            if status == "ROUTE_CALCULATED":
                assignment = request_json_call(
                    dispatch_url,
                    "/internal/v1/dispatch/assign",
                    {
                        "orderId": order_id,
                        "requiredCapacityKg": request.cargo.weightKg,
                    },
                )
                with connect(db_path) as db:
                    db.execute(
                        "UPDATE orders SET driver_id = ?, vehicle_id = ? WHERE id = ?",
                        (assignment["driverId"], assignment["vehicleId"], order_id),
                    )
                set_status(order_id, "ASSIGNED")
                status = "ASSIGNED"
            if status == "ASSIGNED":
                existing_types = order_document_types(order_id)
                for document_type in ("TRANSPORT_WAYBILL", "DRIVER_LOG"):
                    if document_type in existing_types:
                        continue
                    document = request_json_call(
                        document_url,
                        "/internal/v1/documents/generate",
                        {"orderId": order_id, "documentType": document_type},
                    )
                    with connect(db_path) as db:
                        db.execute(
                            """INSERT OR IGNORE INTO order_documents
                               (document_id, order_id, document_type)
                               VALUES (?, ?, ?)""",
                            (document["documentId"], order_id, document_type),
                        )
            return get_order(order_id)
        except ApiError as exc:
            compensation_errors = compensate(order_id)
            try:
                set_status(order_id, "CANCELLED")
            except ApiError as cancel_error:
                compensation_errors.append(
                    f"cancellation failed: {cancel_error.detail}"
                )
            if compensation_errors:
                # A failed cleanup must not be forgotten: retry it in the
                # background so an occupied vehicle cannot leak forever.
                record_pending_compensation(order_id, compensation_errors)
            else:
                clear_pending_compensation(order_id)
            detail = f"Order saga failed: {exc.detail}"
            if compensation_errors:
                detail += "; compensation errors: " + "; ".join(compensation_errors)
            raise ApiError(503, "Order saga failed", detail) from exc

    def ensure_invoiced(db: Connection, order_id: str) -> None:
        row = db.execute(
            "SELECT status FROM orders WHERE id = ?", (order_id,)
        ).fetchone()
        if row is None:
            transition_in_db(db, order_id, "INVOICED")
            return
        status = row["status"]
        if status == "IN_TRANSIT":
            transition_in_db(db, order_id, "DELIVERED")
            status = "DELIVERED"
        if status == "DELIVERED":
            transition_in_db(db, order_id, "INVOICED")
        elif status not in {"INVOICED", "PAID", "CLOSED", "PAYMENT_FAILED"}:
            transition_in_db(db, order_id, "INVOICED")

    def handle_delivery_completed(event: dict[str, Any]) -> None:
        order_id = event["payload"]["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            row = db.execute(
                "SELECT status FROM orders WHERE id = ?", (order_id,)
            ).fetchone()
            if row is None:
                transition_in_db(db, order_id, "DELIVERED")
            elif row["status"] not in {
                "DELIVERED",
                "INVOICED",
                "PAID",
                "CLOSED",
                "PAYMENT_FAILED",
            }:
                transition_in_db(db, order_id, "DELIVERED")

    def handle_invoice_created(event: dict[str, Any]) -> None:
        payload = event["payload"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            db.execute(
                "UPDATE orders SET invoice_id = ? WHERE id = ?",
                (payload["invoiceId"], payload["orderId"]),
            )
            ensure_invoiced(db, payload["orderId"])

    def handle_payment_received(event: dict[str, Any]) -> None:
        payload = event["payload"]
        order_id = payload["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            db.execute(
                "UPDATE orders SET invoice_id = ? WHERE id = ?",
                (payload["invoiceId"], order_id),
            )
            ensure_invoiced(db, order_id)
            transition_in_db(db, order_id, "PAID")
            transition_in_db(db, order_id, "CLOSED")

    def handle_payment_failed(event: dict[str, Any]) -> None:
        payload = event["payload"]
        order_id = payload["orderId"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            db.execute(
                "UPDATE orders SET invoice_id = ? WHERE id = ?",
                (payload["invoiceId"], order_id),
            )
            ensure_invoiced(db, order_id)
            transition_in_db(db, order_id, "PAYMENT_FAILED")

    broker.subscribe("delivery.completed", handle_delivery_completed, "order-service")
    broker.subscribe("invoice.created", handle_invoice_created, "order-service")
    broker.subscribe("payment.received", handle_payment_received, "order-service")
    broker.subscribe("payment.failed", handle_payment_failed, "order-service")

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
            if previous is None:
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
                enqueue_status_event(db, order_id, client_id, None, "NEW")

        if previous is not None:
            previous_id = previous["id"]
            if previous["request_json"] != request_json:
                raise ApiError(
                    409,
                    "Idempotency key conflict",
                    "The key was already used with a different order request.",
                )
            previous_status = previous["status"]
            if previous_status == "CANCELLED":
                # The first compensation may have failed (for example while
                # dispatch was unavailable). Retry it on every replay: both
                # release and document deletion are idempotent.
                compensation_errors = compensate(previous_id)
                if compensation_errors:
                    # Keep the retry alive in the background as well, so the
                    # vehicle is released even if the client never replays.
                    record_pending_compensation(previous_id, compensation_errors)
                else:
                    clear_pending_compensation(previous_id)
                detail = (
                    "The original request was compensated; "
                    "use a new Idempotency-Key to retry."
                )
                if compensation_errors:
                    detail += "; compensation retry errors: " + "; ".join(
                        compensation_errors
                    )
                raise ApiError(503, "Order saga failed", detail)
            if previous_status not in {"NEW", "ROUTE_CALCULATED", "ASSIGNED"}:
                # The saga already succeeded; return the current order even
                # if it has progressed to IN_TRANSIT/DELIVERED/CLOSED.
                return get_order(previous_id)
            with order_lock(previous_id):
                # Re-check inside the lock: a concurrent replay may have
                # completed or compensated the saga while we waited.
                current = get_order(previous_id)
                if current["status"] not in {"NEW", "ROUTE_CALCULATED", "ASSIGNED"}:
                    return current
                if current["status"] == "ASSIGNED" and len(
                    order_document_types(previous_id)
                ) >= 2:
                    return current
                # Interrupted saga: resume from the persisted state instead of
                # returning 409 forever.
                return run_creation_saga(previous_id, request)

        with order_lock(order_id):
            return run_creation_saga(order_id, request)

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
