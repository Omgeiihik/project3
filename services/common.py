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
from typing import Any, Callable, Iterator
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastapi import FastAPI, Request as FastAPIRequest
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException


logger = logging.getLogger("freight.services")
INTERNAL_TOKEN = os.environ.get(
    "FREIGHT_INTERNAL_TOKEN", "local-development-token"
)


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


class InMemoryBroker:
    def __init__(self):
        self._handlers: dict[str, list[EventHandler]] = {}
        self._queue: queue.Queue[tuple[dict[str, Any], int] | None] = queue.Queue()
        self._worker: threading.Thread | None = None
        self._stopping = threading.Event()

    def subscribe(self, event_type: str, handler: EventHandler) -> None:
        self._handlers.setdefault(event_type, []).append(handler)

    def publish(self, event: dict[str, Any]) -> None:
        logger.info("Queued event type=%s id=%s", event["eventType"], event["eventId"])
        self._queue.put((event, 0))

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
            event, attempts = item
            try:
                for handler in self._handlers.get(event["eventType"], []):
                    handler(event)
            except Exception:
                if attempts < 2:
                    logger.exception(
                        "Event handler failed; retrying event %s", event["eventId"]
                    )
                    time.sleep(0.05 * (attempts + 1))
                    self._queue.put((event, attempts + 1))
                else:
                    logger.exception(
                        "Event %s failed after retries", event["eventId"]
                    )
            finally:
                self._queue.task_done()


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
        with urlopen(request, timeout=3) as response:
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
