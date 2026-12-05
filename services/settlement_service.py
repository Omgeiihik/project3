import json
import uuid
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, Header
from pydantic import BaseModel, Field

from services.common import (
    ApiError,
    EventOutbox,
    InMemoryBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
    new_event,
    record_event_once,
    utc_now,
)


class InvoiceRequest(BaseModel):
    orderId: str
    amount: float = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)


class PaymentWebhook(BaseModel):
    invoiceId: str
    status: Literal["SUCCESS", "FAILED"]


def create_app(db_path: Path, broker: InMemoryBroker, order_url: str) -> FastAPI:
    app = FastAPI(title="settlement-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
    with connect(db_path) as db:
        db.executescript(
            """CREATE TABLE IF NOT EXISTS invoices (
                   id TEXT PRIMARY KEY, order_id TEXT NOT NULL UNIQUE,
                   amount REAL NOT NULL, currency TEXT NOT NULL,
                   status TEXT NOT NULL, created_at TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS payment_requests (
                   idempotency_key TEXT PRIMARY KEY, request_json TEXT NOT NULL,
                   response_json TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS processed_events (
                   event_id TEXT PRIMARY KEY
               );"""
        )

    outbox = EventOutbox(db_path, broker)
    app.add_event_handler("startup", outbox.start)
    app.add_event_handler("shutdown", outbox.stop)

    def create_invoice(order_id: str, amount: float, currency: str) -> dict[str, Any]:
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM invoices WHERE order_id = ?", (order_id,)
            ).fetchone()
            if row is None:
                invoice_id = str(uuid.uuid4())
                created_at = utc_now()
                invoice_status = "PENDING"
                db.execute(
                    """INSERT INTO invoices
                       (id, order_id, amount, currency, status, created_at)
                       VALUES (?, ?, ?, ?, 'PENDING', ?)""",
                    (invoice_id, order_id, amount, currency, created_at),
                )
                # Persist the event in the same transaction as the invoice so
                # a crash cannot leave an invoice without invoice.created.
                outbox.enqueue(
                    db,
                    new_event(
                        "invoice.created",
                        {
                            "invoiceId": invoice_id,
                            "orderId": order_id,
                            "amount": amount,
                            "currency": currency,
                        },
                    ),
                )
            else:
                invoice_id = row["id"]
                created_at = row["created_at"]
                invoice_status = row["status"]
                if row["amount"] != amount or row["currency"] != currency:
                    raise ApiError(
                        409,
                        "Invoice already exists",
                        "The order already has an invoice with different terms.",
                    )
        return {
            "id": invoice_id,
            "orderId": order_id,
            "amount": amount,
            "currency": currency,
            "status": invoice_status,
            "createdAt": created_at,
        }

    def handle_delivery_completed(event: dict[str, Any]) -> None:
        with connect(db_path) as db:
            processed = db.execute(
                "SELECT 1 FROM processed_events WHERE event_id = ?",
                (event["eventId"],),
            ).fetchone()
            if processed:
                return
            order_id = event["payload"]["orderId"]
            exists = db.execute(
                "SELECT 1 FROM invoices WHERE order_id = ?", (order_id,)
            ).fetchone()
        if exists is None:
            # The order service provides the agreed price through its persisted order.
            from services.common import request_json

            order = request_json(
                order_url, "GET", f"/internal/v1/orders/{order_id}"
            )[1]
            route = order.get("route") or {}
            amount = float(route.get("price", 0))
            if amount <= 0:
                raise ApiError(409, "Cannot invoice order", "Order has no calculated price.")
            create_invoice(order_id, amount, route.get("currency", "RUB"))
        with connect(db_path) as db:
            record_event_once(db, event["eventId"])

    broker.subscribe("delivery.completed", handle_delivery_completed)

    @app.post("/internal/v1/invoices", status_code=201)
    def issue_invoice(request: InvoiceRequest):
        try:
            order_id = str(uuid.UUID(request.orderId))
        except ValueError as exc:
            raise ApiError(400, "Invalid order ID", "orderId must be a UUID.") from exc
        return create_invoice(order_id, request.amount, request.currency.upper())

    @app.post("/internal/v1/payments/webhook")
    def payment_webhook(
        request: PaymentWebhook,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ):
        try:
            key = str(uuid.UUID(idempotency_key))
            invoice_id = str(uuid.UUID(request.invoiceId))
        except ValueError as exc:
            raise ApiError(
                400, "Invalid idempotency key or invoice ID", "Both values must be UUIDs."
            ) from exc
        request_json = json.dumps(
            {"invoiceId": invoice_id, "status": request.status},
            sort_keys=True,
            separators=(",", ":"),
        )
        replay_event_id: str | None = None
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            replay = db.execute(
                "SELECT request_json, response_json FROM payment_requests WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if replay:
                if replay["request_json"] != request_json:
                    raise ApiError(
                        409,
                        "Idempotency key conflict",
                        "The key was already used with a different payment request.",
                    )
                response_body = json.loads(replay["response_json"])
                replay_event_id = response_body.get("eventId")
            else:
                invoice = db.execute(
                    "SELECT * FROM invoices WHERE id = ?", (invoice_id,)
                ).fetchone()
                if invoice is None:
                    raise ApiError(
                        404, "Invoice not found", f"Invoice {invoice_id} does not exist."
                    )
                if invoice["status"] != "PENDING":
                    raise ApiError(
                        409,
                        "Invoice is not payable",
                        f"Invoice status is {invoice['status']}.",
                    )
                new_status = "PAID" if request.status == "SUCCESS" else "CANCELLED"
                db.execute(
                    "UPDATE invoices SET status = ? WHERE id = ?",
                    (new_status, invoice_id),
                )
                if request.status == "SUCCESS":
                    event_type = "payment.received"
                    payload = {
                        "paymentId": str(uuid.uuid4()),
                        "invoiceId": invoice_id,
                        "orderId": invoice["order_id"],
                        "amount": invoice["amount"],
                        "currency": invoice["currency"],
                    }
                else:
                    event_type = "payment.failed"
                    payload = {
                        "invoiceId": invoice_id,
                        "orderId": invoice["order_id"],
                        "reason": "Payment gateway declined the payment.",
                    }
                event = new_event(event_type, payload)
                response_body = {
                    "invoiceId": invoice_id,
                    "status": new_status,
                    "eventId": event["eventId"],
                }
                db.execute(
                    """INSERT INTO payment_requests
                       (idempotency_key, request_json, response_json)
                       VALUES (?, ?, ?)""",
                    (key, request_json, json.dumps(response_body)),
                )
                # Payment state and event are committed atomically. The outbox
                # publisher retries until subscribers have handled the event.
                outbox.enqueue(db, event)
        if replay_event_id:
            # A callback retry must recover an event that was lost after the
            # payment commit (e.g. while it sat in the in-memory queue).
            # Republishing with the same eventId keeps consumers idempotent.
            outbox.republish(replay_event_id)
        return response_body

    return app
