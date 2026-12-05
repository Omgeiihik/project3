import json
from pathlib import Path

from fastapi import FastAPI, Header, Query, Request
from fastapi.responses import HTMLResponse, Response

from services.common import (
    install_error_handlers,
    install_request_logging,
    request_json,
)


def create_app(order_url: str, tracking_url: str, settlement_url: str, document_url: str) -> FastAPI:
    app = FastAPI(
        title="API Gateway",
        description="Единая точка входа для клиентских запросов.",
    )
    install_error_handlers(app)
    install_request_logging(app)
    home_page = Path(__file__).with_name("home.html").read_text(encoding="utf-8")

    def forward(
        base_url: str,
        path: str,
        method: str = "GET",
        payload: dict | None = None,
        headers: dict[str, str] | None = None,
    ):
        status, body, content_type = request_json(
            base_url, method, path, payload, headers
        )
        if isinstance(body, bytes):
            return Response(content=body, status_code=status, media_type=content_type)
        return Response(
            content=json.dumps(body, ensure_ascii=False),
            status_code=status,
            media_type=content_type,
        )

    @app.post("/api/v1/orders")
    async def create_order(request: Request, idempotency_key: str = Header(alias="Idempotency-Key")):
        payload = await request.json()
        return forward(
            order_url,
            "/api/v1/orders",
            "POST",
            payload,
            {"Idempotency-Key": idempotency_key},
        )

    @app.get("/api/v1/orders")
    def list_orders(page: int = Query(default=0, ge=0), size: int = Query(default=20, ge=1, le=100)):
        return forward(order_url, f"/api/v1/orders?page={page}&size={size}")

    @app.get("/api/v1/orders/{order_id}")
    def get_order(order_id: str):
        return forward(order_url, f"/api/v1/orders/{order_id}")

    @app.get("/api/v1/documents/{document_id}")
    def get_document(document_id: str):
        return forward(document_url, f"/api/v1/documents/{document_id}")

    @app.get("/api/v1/tracking/{order_id}")
    def get_tracking(order_id: str):
        return forward(tracking_url, f"/api/v1/tracking/{order_id}")

    @app.post("/api/v1/tracking/location", status_code=202)
    async def accept_location(request: Request):
        payload = await request.json()
        return forward(
            tracking_url, "/internal/v1/tracking/location", "POST", payload
        )

    @app.post("/api/v1/tracking/{order_id}/start")
    def start_tracking(order_id: str):
        return forward(
            tracking_url, f"/internal/v1/tracking/{order_id}/start", "POST", {}
        )

    @app.post("/api/v1/tracking/{order_id}/complete")
    def complete_tracking(order_id: str):
        return forward(
            tracking_url, f"/internal/v1/tracking/{order_id}/complete", "POST", {}
        )

    @app.post("/api/v1/payments/webhook")
    async def payment_webhook(
        request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ):
        payload = await request.json()
        return forward(
            settlement_url,
            "/internal/v1/payments/webhook",
            "POST",
            payload,
            {"Idempotency-Key": idempotency_key},
        )

    @app.get("/health")
    def health():
        return {"service": "api-gateway", "status": "UP"}

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def home():
        return HTMLResponse(home_page)

    return app
