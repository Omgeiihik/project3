import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI

from services.common import (
    EventBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
    record_event_once,
    utc_now,
)


def create_app(db_path: Path, broker: EventBroker) -> FastAPI:
    app = FastAPI(title="notification-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
    with connect(db_path) as db:
        db.executescript(
            """CREATE TABLE IF NOT EXISTS notifications (
                   id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE,
                   event_type TEXT NOT NULL, order_id TEXT, recipient TEXT,
                   channel TEXT NOT NULL, message TEXT NOT NULL, created_at TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS order_recipients (
                   order_id TEXT PRIMARY KEY, client_id TEXT NOT NULL
               );
               CREATE TABLE IF NOT EXISTS processed_events (
                   event_id TEXT PRIMARY KEY
               );"""
        )

    def notify(event: dict[str, Any]) -> None:
        payload = event["payload"]
        order_id = payload.get("orderId")
        detail = payload.get("newStatus") or payload.get("reason") or event["eventType"]
        with connect(db_path) as db:
            if not record_event_once(db, event["eventId"]):
                return
            recipient = payload.get("recipient") or payload.get("clientId")
            if order_id and recipient:
                db.execute(
                    """INSERT INTO order_recipients(order_id, client_id)
                       VALUES (?, ?) ON CONFLICT(order_id)
                       DO UPDATE SET client_id = excluded.client_id""",
                    (order_id, recipient),
                )
                if payload.get("clientId"):
                    db.execute(
                        """UPDATE notifications SET recipient = ?
                           WHERE order_id = ? AND recipient = 'customer'""",
                        (payload["clientId"], order_id),
                    )
            elif order_id:
                row = db.execute(
                    "SELECT client_id FROM order_recipients WHERE order_id = ?",
                    (order_id,),
                ).fetchone()
                recipient = row["client_id"] if row else None
            recipient = recipient or "customer"
            db.execute(
                """INSERT INTO notifications
                   (event_id, event_type, order_id, recipient, channel, message, created_at)
                   VALUES (?, ?, ?, ?, 'EMAIL', ?, ?)""",
                (
                    event["eventId"],
                    event["eventType"],
                    order_id,
                    recipient,
                    f"{event['eventType']}: {detail}",
                    utc_now(),
                ),
            )

    for event_type in (
        "order.status.changed",
        "delivery.completed",
        "invoice.created",
        "payment.received",
        "payment.failed",
    ):
        broker.subscribe(event_type, notify, "notification-service")

    return app
