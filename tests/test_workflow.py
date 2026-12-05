import json
import socket
import sqlite3
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from services.common import ApiError
from services.routing_service import calculate_quote
from services.server import Runtime


def available_port_base() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class FreightWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.runtime = Runtime(
            data_dir=Path(self.temp_dir.name),
            port_base=available_port_base(),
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
            with urlopen(request, timeout=3) as response:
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
        return response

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

        _, _, failed_order = self.create_order()
        failed_invoiced = self.deliver(failed_order["id"])
        self.pay(failed_invoiced, "FAILED")
        failed = self.wait_for_status(failed_order["id"], "PAYMENT_FAILED")
        self.assertEqual(failed["status"], "PAYMENT_FAILED")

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
