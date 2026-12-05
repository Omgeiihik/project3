import json
import random
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from services.common import ApiError, InMemoryBroker, new_event
from services.routing_service import calculate_quote
from services.server import Runtime


@contextmanager
def db_session(path):
    """Open SQLite, commit on success and always release the file handle."""
    db = sqlite3.connect(path)
    try:
        yield db
        db.commit()
    finally:
        db.close()


def available_port_base() -> int:
    for _ in range(100):
        base = random.randint(20000, 50000)
        sockets = []
        try:
            for port in range(base, base + 8):
                sock = socket.socket()
                sockets.append(sock)
                sock.bind(("127.0.0.1", port))
            return base
        except OSError:
            continue
        finally:
            for sock in sockets:
                sock.close()
    raise RuntimeError("Could not find eight consecutive available TCP ports.")


class FreightWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.runtime = Runtime(
            data_dir=Path(self.temp_dir.name),
            port_base=available_port_base(),
            broker=InMemoryBroker(),
        )
        self.runtime.start()

    def tearDown(self):
        self.runtime.stop()
        self.temp_dir.cleanup()

    def call_gateway(self, method, path, body=None, headers=None):
        encoded = None if body is None else json.dumps(body).encode("utf-8")
        request_headers = {"Accept": "application/json"}
        if encoded is not None:
            request_headers["Content-Type"] = "application/json"
        request_headers.update(headers or {})
        request = Request(
            self.runtime.gateway_url + path,
            data=encoded,
            headers=request_headers,
            method=method,
        )
        try:
            with urlopen(request, timeout=10) as response:
                content = response.read()
                if response.headers.get_content_type() == "application/pdf":
                    return response.status, content
                return response.status, json.loads(content) if content else None
        except HTTPError as exc:
            content = exc.read()
            return exc.code, json.loads(content) if content else None

    def wait_for_status(self, order_id, expected_status):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            _, order = self.call_gateway("GET", f"/api/v1/orders/{order_id}")
            if order["status"] == expected_status:
                return order
            time.sleep(0.05)
        self.fail(f"Order did not reach {expected_status}; last state was {order['status']}")

    def wait_until(self, predicate, message, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.05)
        self.fail(message)

    def wait_outbox_published(self, service, timeout=5):
        db_path = Path(self.temp_dir.name) / f"{service}.sqlite3"

        def pending_count():
            db = sqlite3.connect(db_path)
            try:
                return db.execute(
                    "SELECT COUNT(*) FROM event_outbox WHERE published_at IS NULL"
                ).fetchone()[0]
            finally:
                db.close()

        self.wait_until(
            lambda: pending_count() == 0,
            f"{service} outbox did not publish pending events",
            timeout=timeout,
        )

    def outbox_pending_count(self, service):
        db_path = Path(self.temp_dir.name) / f"{service}.sqlite3"
        db = sqlite3.connect(db_path)
        try:
            return db.execute(
                "SELECT COUNT(*) FROM event_outbox WHERE published_at IS NULL"
            ).fetchone()[0]
        finally:
            db.close()

    def interrupt_order(self, order_id, status, keep_assignment):
        """Reproduce a crash in the middle of the creation saga."""
        order_db = Path(self.temp_dir.name) / "order.sqlite3"
        with db_session(order_db) as db:
            if status == "NEW":
                db.execute(
                    """UPDATE orders SET status = ?, route_json = NULL,
                       driver_id = NULL, vehicle_id = NULL WHERE id = ?""",
                    (status, order_id),
                )
            elif status == "ROUTE_CALCULATED":
                db.execute(
                    """UPDATE orders SET status = ?, driver_id = NULL,
                       vehicle_id = NULL WHERE id = ?""",
                    (status, order_id),
                )
            else:
                db.execute(
                    "UPDATE orders SET status = ? WHERE id = ?", (status, order_id)
                )
            db.execute("DELETE FROM order_documents WHERE order_id = ?", (order_id,))
        if not keep_assignment:
            dispatch_db = Path(self.temp_dir.name) / "dispatch.sqlite3"
            with db_session(dispatch_db) as db:
                db.execute("DELETE FROM assignments WHERE order_id = ?", (order_id,))

    def create_order(self):
        body = {
            "clientId": str(uuid.uuid4()),
            "pickupAddress": "Москва, ул. Ленина, 1",
            "deliveryAddress": "Санкт-Петербург, Невский пр., 10",
            "cargo": {"weightKg": 1500, "volumeM3": 10, "type": "GENERAL"},
        }
        key = str(uuid.uuid4())
        status, order = self.call_gateway(
            "POST",
            "/api/v1/orders",
            body,
            {"Idempotency-Key": key},
        )
        self.assertEqual(status, 201)
        return body, key, order

    def deliver(self, order_id):
        status, _ = self.call_gateway(
            "POST", f"/api/v1/tracking/{order_id}/start", {}
        )
        self.assertEqual(status, 200)
        location_status, _ = self.call_gateway(
            "POST",
            "/api/v1/tracking/location",
            {
                "orderId": order_id,
                "latitude": 55.75,
                "longitude": 37.61,
                "timestamp": "2026-12-05T00:00:00Z",
            },
        )
        self.assertEqual(location_status, 202)
        status, _ = self.call_gateway(
            "POST", f"/api/v1/tracking/{order_id}/complete", {}
        )
        self.assertEqual(status, 202)
        return self.wait_for_status(order_id, "INVOICED")

    def pay(self, order, result):
        key = str(uuid.uuid4())
        payload = {"invoiceId": order["invoiceId"], "status": result}
        status, response = self.call_gateway(
            "POST",
            "/api/v1/payments/webhook",
            payload,
            {"Idempotency-Key": key},
        )
        self.assertEqual(status, 200)
        replay_status, replay = self.call_gateway(
            "POST",
            "/api/v1/payments/webhook",
            payload,
            {"Idempotency-Key": key},
        )
        self.assertEqual(replay_status, 200)
        self.assertEqual(replay, response)
        return response, key, payload

    def test_saga_happy_path_payment_failure_and_idempotency(self):
        body, key, order = self.create_order()
        self.assertEqual(order["status"], "ASSIGNED")
        self.assertGreater(order["route"]["price"], 0)
        self.assertEqual(
            {document["type"] for document in order["documents"]},
            {"TRANSPORT_WAYBILL", "DRIVER_LOG"},
        )
        document_status, pdf = self.call_gateway(
            "GET", f"/api/v1/documents/{order['documents'][0]['documentId']}"
        )
        self.assertEqual(document_status, 200)
        self.assertTrue(pdf.startswith(b"%PDF-1.4"))
        replay_status, replay = self.call_gateway(
            "POST", "/api/v1/orders", body, {"Idempotency-Key": key}
        )
        self.assertEqual(replay_status, 201)
        self.assertEqual(replay["id"], order["id"])
        conflict = dict(body)
        conflict["deliveryAddress"] = "Казань, ул. Баумана, 1"
        conflict_status, problem = self.call_gateway(
            "POST", "/api/v1/orders", conflict, {"Idempotency-Key": key}
        )
        self.assertEqual(conflict_status, 409)
        self.assertEqual(problem["status"], 409)

        invoiced = self.deliver(order["id"])
        self.assertTrue(invoiced["invoiceId"])
        tracking_status, points = self.call_gateway(
            "GET", f"/api/v1/tracking/{order['id']}"
        )
        self.assertEqual(tracking_status, 200)
        self.assertEqual(len(points), 1)
        self.pay(invoiced, "SUCCESS")
        closed = self.wait_for_status(order["id"], "CLOSED")
        self.assertEqual(closed["status"], "CLOSED")

        # A retry with the same Idempotency-Key after the saga has completed
        # must return the original order (current state), not a 409.
        replay_after_close_status, replay_after_close = self.call_gateway(
            "POST", "/api/v1/orders", body, {"Idempotency-Key": key}
        )
        self.assertEqual(replay_after_close_status, 201)
        self.assertEqual(replay_after_close["id"], order["id"])
        self.assertEqual(replay_after_close["status"], "CLOSED")

        _, _, failed_order = self.create_order()
        failed_invoiced = self.deliver(failed_order["id"])
        self.pay(failed_invoiced, "FAILED")
        failed = self.wait_for_status(failed_order["id"], "PAYMENT_FAILED")
        self.assertEqual(failed["status"], "PAYMENT_FAILED")
        self.wait_outbox_published("order")

        deadline = time.monotonic() + 3
        event_types = set()
        while time.monotonic() < deadline:
            db = sqlite3.connect(
                Path(self.temp_dir.name) / "notifications.sqlite3"
            )
            try:
                event_types = {
                    row[0]
                    for row in db.execute(
                        "SELECT DISTINCT event_type FROM notifications"
                    ).fetchall()
                }
            finally:
                db.close()
            if "payment.failed" in event_types:
                break
            time.sleep(0.05)

        db = sqlite3.connect(Path(self.temp_dir.name) / "settlement.sqlite3")
        try:
            invoice_status = db.execute(
                "SELECT status FROM invoices WHERE id = ?",
                (failed_invoiced["invoiceId"],),
            ).fetchone()[0]
        finally:
            db.close()
        self.assertEqual(invoice_status, "CANCELLED")

        db = sqlite3.connect(Path(self.temp_dir.name) / "notifications.sqlite3")
        try:
            recipients = {
                row[0]
                for row in db.execute(
                    """SELECT DISTINCT recipient FROM notifications
                       WHERE order_id = ?""",
                    (order["id"],),
                ).fetchall()
            }
        finally:
            db.close()
        self.assertEqual(recipients, {body["clientId"]})

        self.assertIn("invoice.created", event_types)
        self.assertIn("payment.received", event_types)
        self.assertIn("payment.failed", event_types)
        self.assertTrue(
            all(
                (Path(self.temp_dir.name) / f"{service}.sqlite3").exists()
                for service in (
                    "order",
                    "routing",
                    "dispatch",
                    "documents",
                    "tracking",
                    "settlement",
                    "notifications",
                )
            )
        )

    def test_saga_compensation_releases_vehicle_when_documents_unavailable(self):
        # Simulate a real failure of the synchronous document step after the
        # dispatch step has already assigned a vehicle.
        self.runtime.stop_service("documents")

        key = str(uuid.uuid4())
        body = {
            "clientId": str(uuid.uuid4()),
            "pickupAddress": "Москва, ул. Ленина, 1",
            "deliveryAddress": "Санкт-Петербург, Невский пр., 10",
            "cargo": {"weightKg": 1500, "volumeM3": 10, "type": "GENERAL"},
        }
        status, problem = self.call_gateway(
            "POST", "/api/v1/orders", body, {"Idempotency-Key": key}
        )
        self.assertEqual(status, 503)
        self.assertEqual(problem["status"], 503)
        self.assertIn("Order saga failed", problem["title"])

        db = sqlite3.connect(Path(self.temp_dir.name) / "order.sqlite3")
        try:
            row = db.execute(
                "SELECT id, status FROM orders WHERE idempotency_key = ?", (key,)
            ).fetchone()
        finally:
            db.close()
        self.assertIsNotNone(row)
        order_id, order_status = row
        self.assertEqual(order_status, "CANCELLED")

        _, order = self.call_gateway("GET", f"/api/v1/orders/{order_id}")
        self.assertEqual(order["status"], "CANCELLED")
        self.assertEqual(order["documents"], [])

        db = sqlite3.connect(Path(self.temp_dir.name) / "dispatch.sqlite3")
        try:
            assignments = db.execute(
                "SELECT COUNT(*) FROM assignments WHERE order_id = ?", (order_id,)
            ).fetchone()[0]
        finally:
            db.close()
        self.assertEqual(assignments, 0)

        # Retrying the same compensated request does not create a duplicate.
        replay_status, _ = self.call_gateway(
            "POST", "/api/v1/orders", body, {"Idempotency-Key": key}
        )
        self.assertEqual(replay_status, 503)
        db = sqlite3.connect(Path(self.temp_dir.name) / "order.sqlite3")
        try:
            orders = db.execute(
                "SELECT COUNT(*) FROM orders WHERE idempotency_key = ?", (key,)
            ).fetchone()[0]
        finally:
            db.close()
        self.assertEqual(orders, 1)

    def test_interrupted_saga_resumes_instead_of_returning_conflict(self):
        cases = (
            ("NEW", False),
            ("ROUTE_CALCULATED", False),
            ("ASSIGNED", True),
        )
        for interrupted_status, keep_assignment in cases:
            with self.subTest(status=interrupted_status):
                body, key, order = self.create_order()
                self.interrupt_order(
                    order["id"], interrupted_status, keep_assignment
                )
                status, resumed = self.call_gateway(
                    "POST", "/api/v1/orders", body, {"Idempotency-Key": key}
                )
                self.assertEqual(status, 201)
                self.assertEqual(resumed["id"], order["id"])
                self.assertEqual(resumed["status"], "ASSIGNED")
                self.assertEqual(
                    {document["type"] for document in resumed["documents"]},
                    {"TRANSPORT_WAYBILL", "DRIVER_LOG"},
                )
                # Free the vehicle before the next sub-test so the seed pool
                # of two vehicles is not exhausted.
                with db_session(
                    Path(self.temp_dir.name) / "dispatch.sqlite3"
                ) as db:
                    db.execute(
                        "DELETE FROM assignments WHERE order_id = ?", (order["id"],)
                    )

    def test_failed_compensation_is_retried_until_vehicle_released(self):
        body, key, order = self.create_order()
        order_id = order["id"]

        # Reproduce a crash that lost the documents generated earlier, so the
        # replay resumes the saga and fails at the document step.
        with db_session(Path(self.temp_dir.name) / "order.sqlite3") as db:
            db.execute("DELETE FROM order_documents WHERE order_id = ?", (order_id,))

        # Both compensating calls now fail: release in dispatch and cleanup in
        # documents. The first compensation therefore cannot finish.
        self.runtime.stop_service("documents")
        self.runtime.stop_service("dispatch")
        status, problem = self.call_gateway(
            "POST", "/api/v1/orders", body, {"Idempotency-Key": key}
        )
        self.assertEqual(status, 503)
        self.assertIn("compensation errors", problem["detail"])

        with db_session(Path(self.temp_dir.name) / "order.sqlite3") as db:
            order_status = db.execute(
                "SELECT status FROM orders WHERE id = ?", (order_id,)
            ).fetchone()[0]
            pending = db.execute(
                "SELECT COUNT(*) FROM pending_compensations WHERE order_id = ?",
                (order_id,),
            ).fetchone()[0]
        self.assertEqual(order_status, "CANCELLED")
        self.assertEqual(pending, 1)

        # The vehicle must still be occupied because dispatch was unavailable.
        with db_session(Path(self.temp_dir.name) / "dispatch.sqlite3") as db:
            assignments = db.execute(
                "SELECT COUNT(*) FROM assignments WHERE order_id = ?", (order_id,)
            ).fetchone()[0]
        self.assertEqual(assignments, 1)

        # Once the services are healthy the deferred compensation worker must
        # release the vehicle without requiring another client request.
        self.runtime.start_service("documents")
        self.runtime.start_service("dispatch")

        def compensation_finished():
            with db_session(
                Path(self.temp_dir.name) / "dispatch.sqlite3"
            ) as db:
                remaining = db.execute(
                    "SELECT COUNT(*) FROM assignments WHERE order_id = ?",
                    (order_id,),
                ).fetchone()[0]
            with db_session(Path(self.temp_dir.name) / "order.sqlite3") as db:
                tracked = db.execute(
                    "SELECT COUNT(*) FROM pending_compensations WHERE order_id = ?",
                    (order_id,),
                ).fetchone()[0]
            return remaining == 0 and tracked == 0

        self.wait_until(
            compensation_finished,
            "deferred compensation did not release the assignment",
            timeout=10,
        )

    def test_payment_replay_republishes_event_lost_from_queue(self):
        body, key, order = self.create_order()
        invoiced = self.deliver(order["id"])
        payment, payment_key, payload = self.pay(invoiced, "SUCCESS")
        self.wait_for_status(order["id"], "CLOSED")

        # Simulate losing the already-committed payment event: the in-memory
        # queue is gone and the order never applied the payment.
        self.runtime.broker.stop()
        try:
            with db_session(Path(self.temp_dir.name) / "order.sqlite3") as db:
                db.execute(
                    "UPDATE orders SET status = 'INVOICED' WHERE id = ?",
                    (order["id"],),
                )
                db.execute(
                    "DELETE FROM processed_events WHERE event_id = ?",
                    (payment["eventId"],),
                )
            with db_session(
                Path(self.temp_dir.name) / "settlement.sqlite3"
            ) as db:
                db.execute(
                    "UPDATE event_outbox SET published_at = ? WHERE event_id = ?",
                    ("2026-01-01T00:00:00Z", payment["eventId"]),
                )
        finally:
            self.runtime.broker.start()

        status, replay = self.call_gateway(
            "POST",
            "/api/v1/payments/webhook",
            payload,
            {"Idempotency-Key": payment_key},
        )
        self.assertEqual(status, 200)
        self.assertEqual(replay, payment)

        closed = self.wait_for_status(order["id"], "CLOSED")
        self.assertEqual(closed["status"], "CLOSED")

    def test_paid_order_status_recovers_after_temporary_handler_failure(self):
        _, _, order = self.create_order()
        invoiced = self.deliver(order["id"])
        self.wait_outbox_published("order")

        handlers = self.runtime.broker._handlers["payment.received"]
        handler_index = next(
            index
            for index, handler in enumerate(handlers)
            if handler.__name__ == "handle_payment_received"
        )
        order_handler = handlers[handler_index]
        recovery = {"enabled": False, "failures": 0}

        def fail_status_update_temporarily(event):
            if not recovery["enabled"]:
                recovery["failures"] += 1
                raise RuntimeError("Simulated temporary order status update failure")
            order_handler(event)

        handlers[handler_index] = fail_status_update_temporarily
        try:
            payment_key = str(uuid.uuid4())
            payment_payload = {
                "invoiceId": invoiced["invoiceId"],
                "status": "SUCCESS",
            }
            status, payment = self.call_gateway(
                "POST",
                "/api/v1/payments/webhook",
                payment_payload,
                {"Idempotency-Key": payment_key},
            )
            self.assertEqual(status, 200)

            self.wait_until(
                lambda: recovery["failures"] >= 3,
                "The order status handler did not encounter the injected failure.",
            )
            self.wait_until(
                lambda: self.outbox_pending_count("settlement") == 1,
                "The successful payment event was not retained in the outbox.",
            )
            self.assertEqual(
                self.call_gateway("GET", f"/api/v1/orders/{order['id']}")[1][
                    "status"
                ],
                "INVOICED",
            )
            with db_session(Path(self.temp_dir.name) / "settlement.sqlite3") as db:
                invoice_status = db.execute(
                    "SELECT status FROM invoices WHERE id = ?",
                    (invoiced["invoiceId"],),
                ).fetchone()[0]
            self.assertEqual(invoice_status, "PAID")

            recovery["enabled"] = True
            closed = self.wait_for_status(order["id"], "CLOSED")
            self.assertEqual(closed["status"], "CLOSED")
            self.wait_outbox_published("settlement")
            self.assertEqual(recovery["failures"], 3)
            self.assertTrue(payment["eventId"])
        finally:
            recovery["enabled"] = True
            handlers[handler_index] = order_handler

    def test_order_status_events_are_replayed_from_outbox(self):
        self.runtime.broker.stop()
        try:
            _, _, order = self.create_order()
            with db_session(Path(self.temp_dir.name) / "order.sqlite3") as db:
                rows = db.execute(
                    """SELECT event_json, published_at FROM event_outbox
                       ORDER BY created_at, rowid"""
                ).fetchall()
            events = [json.loads(row[0]) for row in rows]
            self.assertEqual(
                [event["payload"]["newStatus"] for event in events],
                ["NEW", "ROUTE_CALCULATED", "ASSIGNED"],
            )
            self.assertTrue(all(row[1] is None for row in rows))
        finally:
            self.runtime.broker.start()

        self.wait_outbox_published("order")
        tracking_db = sqlite3.connect(Path(self.temp_dir.name) / "tracking.sqlite3")
        try:
            tracked_status = tracking_db.execute(
                "SELECT status FROM shipments WHERE order_id = ?", (order["id"],)
            ).fetchone()[0]
        finally:
            tracking_db.close()
        self.assertEqual(tracked_status, "ASSIGNED")

        notifications_db = sqlite3.connect(
            Path(self.temp_dir.name) / "notifications.sqlite3"
        )
        try:
            notification_count = notifications_db.execute(
                """SELECT COUNT(*) FROM notifications
                   WHERE order_id = ? AND event_type = 'order.status.changed'""",
                (order["id"],),
            ).fetchone()[0]
        finally:
            notifications_db.close()
        self.assertEqual(notification_count, 3)

    def test_delivery_completion_replay_republishes_event_lost_from_queue(self):
        body, key, order = self.create_order()
        order_id = order["id"]
        self.call_gateway("POST", f"/api/v1/tracking/{order_id}/start", {})
        status, _ = self.call_gateway(
            "POST", f"/api/v1/tracking/{order_id}/complete", {}
        )
        self.assertEqual(status, 202)
        invoiced = self.wait_for_status(order_id, "INVOICED")

        with db_session(Path(self.temp_dir.name) / "tracking.sqlite3") as db:
            event_id = db.execute(
                "SELECT completion_event_id FROM shipments WHERE order_id = ?",
                (order_id,),
            ).fetchone()[0]
        self.assertIsNotNone(event_id)

        # Simulate losing delivery.completed: the order is back IN_TRANSIT and
        # the invoice never existed.
        self.runtime.broker.stop()
        try:
            with db_session(Path(self.temp_dir.name) / "order.sqlite3") as db:
                db.execute(
                    "UPDATE orders SET status = 'IN_TRANSIT', invoice_id = NULL "
                    "WHERE id = ?",
                    (order_id,),
                )
                db.execute(
                    "DELETE FROM processed_events WHERE event_id = ?", (event_id,)
                )
            with db_session(
                Path(self.temp_dir.name) / "settlement.sqlite3"
            ) as db:
                db.execute("DELETE FROM invoices WHERE order_id = ?", (order_id,))
                db.execute(
                    "DELETE FROM processed_events WHERE event_id = ?", (event_id,)
                )
                db.execute(
                    "UPDATE event_outbox SET published_at = ? WHERE event_id = ?",
                    ("2026-01-01T00:00:00Z", event_id),
                )
        finally:
            self.runtime.broker.start()

        replay_status, _ = self.call_gateway(
            "POST", f"/api/v1/tracking/{order_id}/complete", {}
        )
        self.assertEqual(replay_status, 202)

        recovered = self.wait_for_status(order_id, "INVOICED")
        self.assertTrue(recovered["invoiceId"])
        self.assertNotEqual(recovered["invoiceId"], invoiced["invoiceId"])

    def test_invoice_created_can_arrive_before_delivery_completed(self):
        _, _, order = self.create_order()
        order_id = order["id"]
        start_status, _ = self.call_gateway(
            "POST", f"/api/v1/tracking/{order_id}/start", {}
        )
        self.assertEqual(start_status, 200)
        self.wait_for_status(order_id, "IN_TRANSIT")

        invoice_event = new_event(
            "invoice.created",
            {
                "invoiceId": str(uuid.uuid4()),
                "orderId": order_id,
                "amount": 100,
                "currency": "RUB",
            },
        )
        self.assertTrue(self.runtime.broker.publish_and_wait(invoice_event))
        invoiced = self.wait_for_status(order_id, "INVOICED")
        self.assertEqual(
            invoiced["invoiceId"], invoice_event["payload"]["invoiceId"]
        )

        delivery_event = new_event(
            "delivery.completed",
            {
                "orderId": order_id,
                "completedAt": "2025-01-01T00:00:00Z",
                "actualRoute": [],
            },
        )
        self.assertTrue(self.runtime.broker.publish_and_wait(delivery_event))
        self.assertEqual(
            self.call_gateway("GET", f"/api/v1/orders/{order_id}")[1]["status"],
            "INVOICED",
        )

    def test_payment_received_can_arrive_before_invoice_and_delivery_events(self):
        _, _, order = self.create_order()
        order_id = order["id"]
        self.call_gateway("POST", f"/api/v1/tracking/{order_id}/start", {})
        self.wait_for_status(order_id, "IN_TRANSIT")

        invoice_id = str(uuid.uuid4())
        payment_event = new_event(
            "payment.received",
            {
                "paymentId": str(uuid.uuid4()),
                "invoiceId": invoice_id,
                "orderId": order_id,
                "amount": 100,
                "currency": "RUB",
            },
        )
        self.assertTrue(self.runtime.broker.publish_and_wait(payment_event))
        closed = self.wait_for_status(order_id, "CLOSED")
        self.assertEqual(closed["invoiceId"], invoice_id)

        invoice_event = new_event(
            "invoice.created",
            {
                "invoiceId": invoice_id,
                "orderId": order_id,
                "amount": 100,
                "currency": "RUB",
            },
        )
        delivery_event = new_event(
            "delivery.completed",
            {
                "orderId": order_id,
                "completedAt": "2025-01-01T00:00:00Z",
                "actualRoute": [],
            },
        )
        self.assertTrue(self.runtime.broker.publish_and_wait(invoice_event))
        self.assertTrue(self.runtime.broker.publish_and_wait(delivery_event))
        self.assertEqual(
            self.call_gateway("GET", f"/api/v1/orders/{order_id}")[1]["status"],
            "CLOSED",
        )

    def test_route_mock_rejects_identical_addresses(self):
        with self.assertRaises(ApiError) as error:
            calculate_quote("Москва", "  москва ", 10)
        self.assertEqual(error.exception.status, 400)

    def test_service_endpoint_requires_gateway_token(self):
        request = Request(self.runtime.service_urls["order"] + "/api/v1/orders")
        with self.assertRaises(HTTPError) as error:
            urlopen(request, timeout=3)
        self.assertEqual(error.exception.code, 403)
        self.assertEqual(
            error.exception.headers.get_content_type(), "application/problem+json"
        )

    def test_gateway_home_page_explains_and_opens_demo(self):
        with urlopen(self.runtime.gateway_url + "/", timeout=3) as response:
            page = response.read().decode("utf-8")
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers.get_content_type(), "text/html")
        self.assertIn("Провести перевозку", page)
        self.assertIn("/docs", page)
        self.assertIn("delivery.completed", page)


if __name__ == "__main__":
    unittest.main()
