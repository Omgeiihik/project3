import json
import logging
import os
import queue
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pika
from fastapi import FastAPI, Request as FastAPIRequest
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException


logger = logging.getLogger("freight.services")
INTERNAL_TOKEN = os.environ.get(
    "FREIGHT_INTERNAL_TOKEN", "local-development-token"
)
HTTP_TIMEOUT_SECONDS = float(os.environ.get("FREIGHT_HTTP_TIMEOUT", "10"))


class ApiError(Exception):
    def __init__(self, status: int, title: str, detail: str):
        super().__init__(detail)
        self.status = status
        self.title = title
        self.detail = detail


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def api_error_handler(_request: FastAPIRequest, exc: ApiError):
        return JSONResponse(
            status_code=exc.status,
            media_type="application/problem+json",
            content={
                "type": "about:blank",
                "title": exc.title,
                "status": exc.status,
                "detail": exc.detail,
            },
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        _request: FastAPIRequest, exc: RequestValidationError
    ):
        details = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors()
        )
        return JSONResponse(
            status_code=400,
            media_type="application/problem+json",
            content={
                "type": "about:blank",
                "title": "Invalid request",
                "status": 400,
                "detail": details,
            },
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_error_handler(_request: FastAPIRequest, exc: StarletteHTTPException):
        return JSONResponse(
            status_code=exc.status_code,
            media_type="application/problem+json",
            content={
                "type": "about:blank",
                "title": "HTTP error",
                "status": exc.status_code,
                "detail": str(exc.detail),
            },
        )

    @app.exception_handler(json.JSONDecodeError)
    async def malformed_json_handler(
        _request: FastAPIRequest, exc: json.JSONDecodeError
    ):
        return JSONResponse(
            status_code=400,
            media_type="application/problem+json",
            content={
                "type": "about:blank",
                "title": "Malformed JSON",
                "status": 400,
                "detail": str(exc),
            },
        )

    @app.exception_handler(Exception)
    async def unexpected_error_handler(_request: FastAPIRequest, exc: Exception):
        logger.exception("Unhandled service error: %s", exc)
        return JSONResponse(
            status_code=500,
            media_type="application/problem+json",
            content={
                "type": "about:blank",
                "title": "Internal server error",
                "status": 500,
                "detail": "The service failed to process the request.",
            },
        )


def install_request_logging(app: FastAPI) -> None:
    @app.middleware("http")
    async def log_requests(request: FastAPIRequest, call_next):
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            logger.exception(
                "%s %s failed", request.method, request.url.path
            )
            raise
        elapsed_ms = (time.perf_counter() - started) * 1000
        logger.info(
            "%s %s -> %s (%.1f ms)",
            request.method,
            request.url.path,
            response.status_code,
            elapsed_ms,
        )
        return response


def install_internal_auth(app: FastAPI) -> None:
    @app.middleware("http")
    async def require_gateway(request: FastAPIRequest, call_next):
        if request.headers.get("X-Internal-Service-Token") != INTERNAL_TOKEN:
            return JSONResponse(
                status_code=403,
                media_type="application/problem+json",
                content={
                    "type": "about:blank",
                    "title": "Forbidden",
                    "status": 403,
                    "detail": "Service endpoints are accessible only through the API Gateway.",
                },
            )
        return await call_next(request)


@contextmanager
def connect(db_path: Path) -> Iterator[sqlite3.Connection]:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db_path, timeout=10)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA journal_mode = WAL")
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def record_event_once(db: sqlite3.Connection, event_id: str) -> bool:
    cursor = db.execute(
        "INSERT OR IGNORE INTO processed_events(event_id) VALUES (?)", (event_id,)
    )
    return cursor.rowcount == 1


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def new_event(event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "occurredAt": utc_now(),
        "schemaVersion": 1,
        "payload": payload,
    }


EventHandler = Callable[[dict[str, Any]], None]


CompletionCallback = Callable[[bool], None]

# (event, attempt number, optional delivery callback)
BrokerItem = tuple[dict[str, Any], int, CompletionCallback | None]


class EventBroker(Protocol):
    def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        subscriber: str | None = None,
    ) -> None: ...

    def publish_and_wait(
        self, event: dict[str, Any], timeout: float = 30.0
    ) -> bool: ...

    def start(self) -> None: ...

    def stop(self) -> None: ...


class InMemoryBroker:
    def __init__(self):
        self._handlers: dict[str, list[EventHandler]] = {}
        self._queue: queue.Queue[BrokerItem | None] = queue.Queue()
        self._worker: threading.Thread | None = None
        self._stopping = threading.Event()

    def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        subscriber: str | None = None,
    ) -> None:
        self._handlers.setdefault(event_type, []).append(handler)

    def publish(
        self,
        event: dict[str, Any],
        on_done: CompletionCallback | None = None,
    ) -> None:
        logger.info("Queued event type=%s id=%s", event["eventType"], event["eventId"])
        self._queue.put((event, 0, on_done))

    def publish_and_wait(
        self, event: dict[str, Any], timeout: float = 30.0
    ) -> bool:
        """Publish and wait until subscribers finish (or retries are exhausted).

        Used by the transactional outbox: an event is only marked delivered
        after its handlers actually ran. If the worker is not running, the
        event stays pending in the outbox for a later attempt.
        """
        if not (self._worker and self._worker.is_alive()):
            return False
        done = threading.Event()
        delivered = {"ok": False}

        def on_done(ok: bool) -> None:
            delivered["ok"] = ok
            done.set()

        self.publish(event, on_done=on_done)
        if not done.wait(timeout):
            logger.warning("Timed out waiting for event %s", event["eventId"])
            return False
        return delivered["ok"]

    def start(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stopping.clear()
        self._worker = threading.Thread(
            target=self._consume, name="in-memory-event-broker", daemon=True
        )
        self._worker.start()

    def stop(self) -> None:
        if self._worker:
            self._queue.join()
            self._stopping.set()
            self._queue.put(None)
            self._worker.join(timeout=3)

    def _consume(self) -> None:
        while not self._stopping.is_set():
            item = self._queue.get()
            if item is None:
                self._queue.task_done()
                continue
            event, attempts, on_done = item
            failed_handlers: list[str] = []
            try:
                # Isolate subscribers: a broken handler must not prevent the
                # remaining subscribers from receiving the event.
                for handler in self._handlers.get(event["eventType"], []):
                    try:
                        handler(event)
                    except Exception:
                        name = getattr(handler, "__name__", repr(handler))
                        failed_handlers.append(name)
                        logger.exception(
                            "Event handler %s failed for event %s",
                            name,
                            event["eventId"],
                        )
            finally:
                if failed_handlers and attempts < 2:
                    logger.warning(
                        "Retrying event %s (attempt %s) for failed handlers: %s",
                        event["eventId"],
                        attempts + 2,
                        ", ".join(failed_handlers),
                    )
                    time.sleep(0.05 * (attempts + 1))
                    self._queue.put((event, attempts + 1, on_done))
                else:
                    if failed_handlers:
                        logger.error(
                            "Event %s dropped after retries; failed handlers: %s",
                            event["eventId"],
                            ", ".join(failed_handlers),
                        )
                    if on_done is not None:
                        try:
                            on_done(not failed_handlers)
                        except Exception:
                            logger.exception("Event completion callback failed")
                self._queue.task_done()


class RabbitMQBroker:
    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        exchange: str = "freight.events",
        queue_prefix: str = "freight",
    ):
        self.host = host or os.environ.get("RABBITMQ_HOST", "localhost")
        self.port = port or int(os.environ.get("RABBITMQ_PORT", "5672"))
        self.username = username or os.environ.get("RABBITMQ_USER", "guest")
        self.password = password or os.environ.get("RABBITMQ_PASSWORD", "guest")
        self.exchange = exchange
        self.queue_prefix = queue_prefix
        self._subscriptions: list[tuple[str, EventHandler, str, str]] = []
        self._threads: list[threading.Thread] = []
        self._connections: dict[str, tuple[Any, Any]] = {}
        self._connections_lock = threading.Lock()
        self._stopping = threading.Event()

    def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        subscriber: str | None = None,
    ) -> None:
        if not subscriber:
            raise ValueError("RabbitMQ subscriptions require a subscriber name.")
        queue_name = f"{self.queue_prefix}.{subscriber}.{event_type}"
        if any(existing_queue == queue_name for _, _, _, existing_queue in self._subscriptions):
            raise ValueError(f"Duplicate RabbitMQ subscription queue: {queue_name}")
        self._subscriptions.append((event_type, handler, subscriber, queue_name))

    def _connection_parameters(self) -> pika.ConnectionParameters:
        return pika.ConnectionParameters(
            host=self.host,
            port=self.port,
            credentials=pika.PlainCredentials(self.username, self.password),
            heartbeat=30,
            blocked_connection_timeout=10,
            connection_attempts=1,
            socket_timeout=5,
        )

    def publish_and_wait(
        self, event: dict[str, Any], timeout: float = 30.0
    ) -> bool:
        del timeout
        try:
            with pika.BlockingConnection(self._connection_parameters()) as connection:
                channel = connection.channel()
                channel.exchange_declare(
                    exchange=self.exchange,
                    exchange_type="topic",
                    durable=True,
                )
                channel.confirm_delivery()
                channel.basic_publish(
                    exchange=self.exchange,
                    routing_key=event["eventType"],
                    body=json.dumps(event),
                    properties=pika.BasicProperties(
                        content_type="application/json",
                        delivery_mode=2,
                        message_id=event["eventId"],
                    ),
                    mandatory=True,
                )
                return True
        except (pika.exceptions.AMQPError, OSError) as exc:
            logger.warning(
                "RabbitMQ did not confirm event %s: %s",
                event.get("eventId"),
                exc,
            )
            return False

    def start(self) -> None:
        if any(thread.is_alive() for thread in self._threads):
            return
        self._stopping.clear()
        self._threads = []
        for event_type, handler, subscriber, queue_name in self._subscriptions:
            thread = threading.Thread(
                target=self._consume,
                args=(event_type, handler, subscriber, queue_name),
                name=f"rabbitmq-{subscriber}-{event_type}",
                daemon=True,
            )
            self._threads.append(thread)
            thread.start()

    def stop(self) -> None:
        self._stopping.set()
        with self._connections_lock:
            connections = list(self._connections.values())
        for connection, channel in connections:
            try:
                connection.add_callback_threadsafe(channel.stop_consuming)
            except pika.exceptions.AMQPError:
                logger.debug("RabbitMQ consumer connection already closed")
        for thread in self._threads:
            thread.join(timeout=5)

    def _consume(
        self,
        event_type: str,
        handler: EventHandler,
        subscriber: str,
        queue_name: str,
    ) -> None:
        while not self._stopping.is_set():
            connection = None
            try:
                connection = pika.BlockingConnection(self._connection_parameters())
                channel = connection.channel()
                channel.exchange_declare(
                    exchange=self.exchange,
                    exchange_type="topic",
                    durable=True,
                )
                channel.queue_declare(queue=queue_name, durable=True)
                channel.queue_bind(
                    exchange=self.exchange,
                    queue=queue_name,
                    routing_key=event_type,
                )
                channel.basic_qos(prefetch_count=1)

                def handle_message(ch, method, _properties, body):
                    try:
                        event = json.loads(body.decode("utf-8"))
                        if event.get("eventType") != event_type:
                            raise ValueError(
                                f"Unexpected event type in queue {queue_name}"
                            )
                        handler(event)
                    except Exception:
                        logger.exception(
                            "RabbitMQ subscriber %s failed for event %s",
                            subscriber,
                            method.delivery_tag,
                        )
                        time.sleep(0.25)
                        ch.basic_nack(
                            delivery_tag=method.delivery_tag,
                            requeue=True,
                        )
                    else:
                        ch.basic_ack(delivery_tag=method.delivery_tag)

                channel.basic_consume(
                    queue=queue_name,
                    on_message_callback=handle_message,
                    auto_ack=False,
                )
                with self._connections_lock:
                    self._connections[queue_name] = (connection, channel)
                if not self._stopping.is_set():
                    channel.start_consuming()
            except (pika.exceptions.AMQPError, OSError) as exc:
                if not self._stopping.is_set():
                    logger.warning(
                        "RabbitMQ consumer %s disconnected: %s",
                        queue_name,
                        exc,
                    )
            except Exception:
                logger.exception(
                    "Unexpected RabbitMQ consumer failure for queue %s",
                    queue_name,
                )
            finally:
                with self._connections_lock:
                    self._connections.pop(queue_name, None)
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except pika.exceptions.AMQPError:
                        logger.debug("RabbitMQ consumer connection closed during retry")
            self._stopping.wait(1)


class EventOutbox:
    """Transactional outbox for events that must survive a process crash.

    The state change and event row are committed in one SQLite transaction.
    The publisher marks an event as published only after the broker confirms
    it has been accepted by durable queues. Consumers acknowledge messages
    after their handlers complete; failed handlers leave messages in RabbitMQ
    for redelivery.
    """

    def __init__(self, db_path: Path, broker: EventBroker, interval: float = 0.5):
        self.db_path = db_path
        self.broker = broker
        self.interval = interval
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None
        with connect(db_path) as db:
            db.execute(
                """CREATE TABLE IF NOT EXISTS event_outbox (
                       event_id TEXT PRIMARY KEY,
                       event_json TEXT NOT NULL,
                       created_at TEXT NOT NULL,
                       published_at TEXT,
                       revision INTEGER NOT NULL DEFAULT 0
                   )"""
            )
            columns = {
                row["name"] for row in db.execute("PRAGMA table_info(event_outbox)")
            }
            if "revision" not in columns:
                db.execute(
                    "ALTER TABLE event_outbox "
                    "ADD COLUMN revision INTEGER NOT NULL DEFAULT 0"
                )

    def enqueue(self, db: sqlite3.Connection, event: dict[str, Any]) -> None:
        """Insert an event using the caller's transaction."""
        db.execute(
            """INSERT OR IGNORE INTO event_outbox
               (event_id, event_json, created_at, published_at, revision)
               VALUES (?, ?, ?, NULL, 0)""",
            (event["eventId"], json.dumps(event), utc_now()),
        )

    def republish(self, event_id: str) -> bool:
        """Make a previously stored event pending again (same eventId).

        The revision is bumped so an in-flight flush cannot mark the event as
        delivered after the replay requested another delivery.
        """
        with connect(self.db_path) as db:
            cursor = db.execute(
                """UPDATE event_outbox
                   SET published_at = NULL, revision = revision + 1
                   WHERE event_id = ?""",
                (event_id,),
            )
            return cursor.rowcount > 0

    def pending_count(self) -> int:
        with connect(self.db_path) as db:
            return db.execute(
                "SELECT COUNT(*) FROM event_outbox WHERE published_at IS NULL"
            ).fetchone()[0]

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stopping.clear()
        self._thread = threading.Thread(
            target=self._run, name=f"event-outbox-{self.db_path.stem}", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stopping.set()
        if self._thread:
            self._thread.join(timeout=3)

    def _run(self) -> None:
        while not self._stopping.is_set():
            try:
                self.flush_once()
            except Exception:
                logger.exception("Event outbox flush failed")
            self._stopping.wait(self.interval)

    def flush_once(self) -> None:
        with connect(self.db_path) as db:
            rows = db.execute(
                """SELECT event_id, event_json, revision FROM event_outbox
                   WHERE published_at IS NULL
                   ORDER BY created_at, rowid LIMIT 50"""
            ).fetchall()
        for row in rows:
            if self._stopping.is_set():
                return
            event = json.loads(row["event_json"])
            # Do not stop on failure: a later event may unblock this one.
            if not self.broker.publish_and_wait(event):
                continue
            with connect(self.db_path) as db:
                db.execute(
                    """UPDATE event_outbox SET published_at = ?
                       WHERE event_id = ? AND published_at IS NULL
                         AND revision = ?""",
                    (utc_now(), row["event_id"], row["revision"]),
                )


def request_json(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, Any, str]:
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    request_headers = {
        "Accept": "application/json",
        "X-Internal-Service-Token": INTERNAL_TOKEN,
    }
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    request = Request(
        f"{base_url.rstrip('/')}/{path.lstrip('/')}",
        data=body,
        headers=request_headers,
        method=method,
    )
    try:
        with urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
            content = response.read()
            content_type = response.headers.get("Content-Type", "application/json")
            logger.info("HTTP %s %s -> %s", method, path, response.status)
            return response.status, _decode_body(content, content_type), content_type
    except HTTPError as exc:
        logger.warning("HTTP %s %s -> %s", method, path, exc.code)
        content = exc.read()
        content_type = exc.headers.get("Content-Type", "application/problem+json")
        try:
            decoded = _decode_body(content, content_type)
        except (UnicodeDecodeError, json.JSONDecodeError):
            decoded = {}
        detail = decoded.get("detail", str(exc)) if isinstance(decoded, dict) else str(exc)
        title = decoded.get("title", "Downstream service error") if isinstance(decoded, dict) else "Downstream service error"
        raise ApiError(exc.code, title, detail) from exc
    except (URLError, TimeoutError) as exc:
        logger.warning("HTTP %s %s unavailable: %s", method, path, exc)
        raise ApiError(503, "Service unavailable", f"Could not reach {base_url}: {exc}") from exc


def _decode_body(body: bytes, content_type: str) -> Any:
    if "json" in content_type:
        return json.loads(body.decode("utf-8")) if body else {}
    return body
