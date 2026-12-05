import sqlite3
import tempfile
import threading
import unittest
import uuid
from pathlib import Path

from services.common import (
    EventOutbox,
    InMemoryBroker,
    connect,
    new_event,
    record_event_once,
    utc_now,
)
from services.document_service import _make_pdf
from services.order_service import ORDER_STATUSES, TRANSITIONS
from services.routing_service import calculate_quote


class EventEnvelopeTests(unittest.TestCase):
    def test_event_envelope_matches_documented_contract(self):
        event = new_event("order.status.changed", {"orderId": str(uuid.uuid4())})
        self.assertEqual(
            set(event), {"eventId", "eventType", "occurredAt", "schemaVersion", "payload"}
        )
        uuid.UUID(event["eventId"])
        self.assertEqual(event["eventType"], "order.status.changed")
        self.assertEqual(event["schemaVersion"], 1)
        self.assertTrue(event["occurredAt"].endswith("Z"))

    def test_utc_now_is_utc_timestamp(self):
        value = utc_now()
        self.assertTrue(value.endswith("Z"))
        self.assertIn("T", value)

    def test_processed_events_are_deduplicated(self):
        db = sqlite3.connect(":memory:")
        try:
            db.execute("CREATE TABLE processed_events (event_id TEXT PRIMARY KEY)")
            event_id = str(uuid.uuid4())
            self.assertTrue(record_event_once(db, event_id))
            self.assertFalse(record_event_once(db, event_id))
        finally:
            db.close()


class InMemoryBrokerTests(unittest.TestCase):
    def test_broker_delivers_event_to_all_subscribers(self):
        broker = InMemoryBroker()
        received = []
        lock = threading.Lock()

        def collect(event):
            with lock:
                received.append(event["eventId"])

        broker.subscribe("demo.event", collect)
        broker.subscribe("demo.event", collect)
        broker.start()
        try:
            event = new_event("demo.event", {"value": 1})
            broker.publish(event)
        finally:
            broker.stop()

        self.assertEqual(received, [event["eventId"], event["eventId"]])

    def test_failing_subscriber_does_not_starve_other_subscribers(self):
        broker = InMemoryBroker()
        attempts = []
        second_received = threading.Event()
        third_received = threading.Event()

        def always_fails(event):
            attempts.append(event["eventId"])
            raise RuntimeError("simulated subscriber failure")

        broker.subscribe("demo.event", always_fails)
        broker.subscribe("demo.event", lambda event: second_received.set())
        broker.subscribe("demo.event", lambda event: third_received.set())
        broker.start()
        stopped = False
        try:
            with self.assertLogs("freight.services", level="ERROR"):
                broker.publish(new_event("demo.event", {"value": 2}))
                self.assertTrue(second_received.wait(2))
                self.assertTrue(third_received.wait(2))
                broker.stop()
                stopped = True
        finally:
            if not stopped:
                broker.stop()

        # One initial delivery plus two retries for the broken subscriber.
        self.assertEqual(len(attempts), 3)


class OrderStateMachineTests(unittest.TestCase):
    def test_every_status_has_transition_rules(self):
        self.assertEqual(set(TRANSITIONS), ORDER_STATUSES)
        self.assertEqual(TRANSITIONS["CANCELLED"], set())
        self.assertEqual(TRANSITIONS["CLOSED"], set())
        self.assertEqual(TRANSITIONS["PAYMENT_FAILED"], set())

    def test_happy_path_is_reachable(self):
        path = [
            "NEW",
            "ROUTE_CALCULATED",
            "ASSIGNED",
            "IN_TRANSIT",
            "DELIVERED",
            "INVOICED",
            "PAID",
            "CLOSED",
        ]
        for current, following in zip(path, path[1:]):
            self.assertIn(following, TRANSITIONS[current])

    def test_payment_failure_is_reachable_only_after_invoice(self):
        self.assertIn("PAYMENT_FAILED", TRANSITIONS["INVOICED"])
        self.assertNotIn("PAYMENT_FAILED", TRANSITIONS["ASSIGNED"])
        self.assertNotIn("PAYMENT_FAILED", TRANSITIONS["IN_TRANSIT"])


class RoutingQuoteTests(unittest.TestCase):
    def test_quote_is_deterministic_and_priced(self):
        first = calculate_quote("Москва, ул. Ленина, 1", "Санкт-Петербург, Невский пр., 10", 1500)
        second = calculate_quote("Москва, ул. Ленина, 1", "Санкт-Петербург, Невский пр., 10", 1500)
        self.assertEqual(first, second)
        self.assertGreater(first["distanceKm"], 0)
        self.assertGreater(first["estimatedDurationMin"], 0)
        self.assertGreater(first["price"], 0)
        self.assertEqual(first["currency"], "RUB")

    def test_identical_addresses_are_rejected(self):
        from services.common import ApiError

        with self.assertRaises(ApiError) as error:
            calculate_quote("Москва", "  москва ", 10)
        self.assertEqual(error.exception.status, 400)


class DocumentTests(unittest.TestCase):
    def test_generated_document_is_a_pdf(self):
        pdf = _make_pdf("TRANSPORT_WAYBILL for order (demo)")
        self.assertTrue(pdf.startswith(b"%PDF-1.4"))
        self.assertTrue(pdf.rstrip().endswith(b"%%EOF"))
        self.assertIn(b"xref", pdf)


class BrokerAckTests(unittest.TestCase):
    def test_publish_and_wait_reports_success(self):
        broker = InMemoryBroker()
        received = threading.Event()
        broker.subscribe("demo.ack", lambda event: received.set())
        broker.start()
        try:
            self.assertTrue(
                broker.publish_and_wait(new_event("demo.ack", {"value": 1}), timeout=5)
            )
        finally:
            broker.stop()
        self.assertTrue(received.is_set())

    def test_publish_and_wait_reports_failure_after_retries(self):
        broker = InMemoryBroker()

        def always_fails(event):
            raise RuntimeError("simulated handler failure")

        broker.subscribe("demo.ack", always_fails)
        broker.start()
        try:
            with self.assertLogs("freight.services", level="ERROR"):
                delivered = broker.publish_and_wait(
                    new_event("demo.ack", {"value": 2}), timeout=5
                )
        finally:
            broker.stop()
        self.assertFalse(delivered)


class EventOutboxTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "outbox.sqlite3"

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_pending_event_survives_restart_and_is_delivered(self):
        broker = InMemoryBroker()
        received = []
        broker.subscribe("demo.outbox", lambda event: received.append(event["eventId"]))
        broker.start()
        try:
            outbox = EventOutbox(self.db_path, broker)
            event = new_event("demo.outbox", {"value": 1})
            with connect(self.db_path) as db:
                outbox.enqueue(db, event)
            self.assertEqual(outbox.pending_count(), 1)

            # Simulate a process restart before the event was delivered.
            restarted = EventOutbox(self.db_path, broker)
            restarted.flush_once()
        finally:
            broker.stop()

        self.assertEqual(received, [event["eventId"]])
        self.assertEqual(restarted.pending_count(), 0)

    def test_republish_requests_another_delivery(self):
        broker = InMemoryBroker()
        received = []
        broker.subscribe("demo.outbox", lambda event: received.append(event["eventId"]))
        broker.start()
        try:
            outbox = EventOutbox(self.db_path, broker)
            event = new_event("demo.outbox", {"value": 3})
            with connect(self.db_path) as db:
                outbox.enqueue(db, event)
            outbox.flush_once()
            self.assertEqual(outbox.pending_count(), 0)

            self.assertTrue(outbox.republish(event["eventId"]))
            self.assertEqual(outbox.pending_count(), 1)
            outbox.flush_once()
        finally:
            broker.stop()

        self.assertEqual(received, [event["eventId"], event["eventId"]])
        self.assertEqual(outbox.pending_count(), 0)

    def test_unknown_event_cannot_be_republished(self):
        outbox = EventOutbox(self.db_path, InMemoryBroker())
        self.assertFalse(outbox.republish(str(uuid.uuid4())))


if __name__ == "__main__":
    unittest.main()
