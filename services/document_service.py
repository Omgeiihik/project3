import uuid
from pathlib import Path
from typing import Literal

from fastapi import FastAPI
from fastapi.responses import Response
from pydantic import BaseModel

from services.common import (
    ApiError,
    InMemoryBroker,
    connect,
    install_error_handlers,
    install_internal_auth,
    install_request_logging,
    utc_now,
)


class GenerateRequest(BaseModel):
    orderId: str
    documentType: Literal["TRANSPORT_WAYBILL", "DRIVER_LOG"]


def _make_pdf(text: str) -> bytes:
    safe_text = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    stream = f"BT /F1 12 Tf 50 750 Td ({safe_text}) Tj ET".encode("ascii")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n" + stream + b"\nendstream",
    ]
    pdf = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for index, body in enumerate(objects, start=1):
        offsets.append(len(pdf))
        pdf.extend(f"{index} 0 obj\n".encode("ascii") + body + b"\nendobj\n")
    xref_offset = len(pdf)
    pdf.extend(f"xref\n0 {len(offsets)}\n".encode("ascii"))
    pdf.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        pdf.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    pdf.extend(
        f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n".encode(
            "ascii"
        )
    )
    return bytes(pdf)


def create_app(db_path: Path, _broker: InMemoryBroker) -> FastAPI:
    app = FastAPI(title="document-service")
    install_error_handlers(app)
    install_internal_auth(app)
    install_request_logging(app)
    with connect(db_path) as db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS documents (
                id TEXT PRIMARY KEY, order_id TEXT NOT NULL,
                document_type TEXT NOT NULL, created_at TEXT NOT NULL,
                UNIQUE(order_id, document_type)
            )"""
        )

    @app.post("/internal/v1/documents/generate")
    def generate_document(request: GenerateRequest):
        try:
            order_id = str(uuid.UUID(request.orderId))
        except ValueError as exc:
            raise ApiError(400, "Invalid order ID", "orderId must be a UUID.") from exc

        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                """SELECT id, order_id, document_type, created_at
                   FROM documents WHERE order_id = ? AND document_type = ?""",
                (order_id, request.documentType),
            ).fetchone()
            if row is None:
                document_id = str(uuid.uuid4())
                created_at = utc_now()
                db.execute(
                    """INSERT INTO documents(id, order_id, document_type, created_at)
                       VALUES (?, ?, ?, ?)""",
                    (document_id, order_id, request.documentType, created_at),
                )
            else:
                document_id, created_at = row["id"], row["created_at"]
        return {
            "documentId": document_id,
            "orderId": order_id,
            "type": request.documentType,
            "url": f"/api/v1/documents/{document_id}",
            "createdAt": created_at,
        }

    @app.get("/api/v1/documents/{document_id}")
    def get_document(document_id: str):
        with connect(db_path) as db:
            row = db.execute(
                "SELECT order_id, document_type FROM documents WHERE id = ?",
                (document_id,),
            ).fetchone()
        if row is None:
            raise ApiError(404, "Document not found", f"Document {document_id} does not exist.")
        pdf = _make_pdf(
            f"{row['document_type']} for order {row['order_id']} (generated mock)"
        )
        return Response(content=pdf, media_type="application/pdf")

    @app.delete("/internal/v1/documents/order/{order_id}")
    def delete_order_documents(order_id: str):
        with connect(db_path) as db:
            db.execute("DELETE FROM documents WHERE order_id = ?", (order_id,))
        return {"orderId": order_id, "deleted": True}

    return app
