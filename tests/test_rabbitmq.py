import os
import threading
import time
import unittest
import uuid

import pika

from services.common import RabbitMQBroker, new_event


@unittest.skipUnless(
    os.environ.get("RABBITMQ_HOST"),
    "Set RABBITMQ_HOST to run RabbitMQ integration tests.",
)
class RabbitMQBrokerTests(unittest.TestCase):
    def test_persistent_message_survives_consumer_restart(self):
        prefix = f"test-{uuid.uuid4().hex}"
        event_type = "tests.rabbitmq.durable"
        subscriber = "smoke"
        queue_name = f"{prefix}.{subscriber}.{event_type}"
        first_received = threading.Event()
        second_received = threading.Event()
        pending_event = new_event(event_type, {"survivesRestart": True})
        broker_one = RabbitMQBroker(queue_prefix=prefix)
        broker_two = RabbitMQBroker(queue_prefix=prefix)
        broker_one.subscribe(
            event_type,
            lambda _event: first_received.set(),
            subscriber,
        )

        def receive_pending_event(event):
            if event["eventId"] == pending_event["eventId"]:
                second_received.set()

        broker_two.subscribe(
            event_type,
            receive_pending_event,
            subscriber,
        )

        try:
            broker_one.start()
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if broker_one.publish_and_wait(new_event(event_type, {"probe": True})):
                    break
                time.sleep(0.1)
            else:
                self.fail("RabbitMQ did not confirm the probe event.")
            self.assertTrue(first_received.wait(5))
            broker_one.stop()

            publisher = RabbitMQBroker(queue_prefix=prefix)
            self.assertTrue(publisher.publish_and_wait(pending_event))

            broker_two.start()
            self.assertTrue(
                second_received.wait(10),
                "The durable queue did not deliver its pending event after restart.",
            )
        finally:
            broker_one.stop()
            broker_two.stop()
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=broker_one.host,
                    port=broker_one.port,
                    credentials=pika.PlainCredentials(
                        broker_one.username, broker_one.password
                    ),
                    socket_timeout=5,
                )
            )
            try:
                connection.channel().queue_delete(queue=queue_name)
            finally:
                connection.close()


if __name__ == "__main__":
    unittest.main()
