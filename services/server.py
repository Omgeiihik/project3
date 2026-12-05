import logging
import os
import threading
import time
from pathlib import Path

import uvicorn
from fastapi import FastAPI

from services.common import EventBroker, RabbitMQBroker
from services.dispatch_service import create_app as create_dispatch_app
from services.document_service import create_app as create_document_app
from services.gateway import create_app as create_gateway_app
from services.notification_service import create_app as create_notification_app
from services.order_service import create_app as create_order_app
from services.routing_service import create_app as create_routing_app
from services.settlement_service import create_app as create_settlement_app
from services.tracking_service import create_app as create_tracking_app


class Runtime:
    def __init__(
        self,
        data_dir: Path | None = None,
        port_base: int = 8000,
        broker: EventBroker | None = None,
    ):
        self.data_dir = data_dir or Path(
            os.environ.get(
                "FREIGHT_DATA_DIR", Path(__file__).resolve().parent.parent / "data"
            )
        )
        self.port_base = port_base
        self.broker = broker or RabbitMQBroker()
        self.service_urls = {
            "gateway": f"http://127.0.0.1:{port_base}",
            "order": f"http://127.0.0.1:{port_base + 1}",
            "routing": f"http://127.0.0.1:{port_base + 2}",
            "dispatch": f"http://127.0.0.1:{port_base + 3}",
            "documents": f"http://127.0.0.1:{port_base + 4}",
            "tracking": f"http://127.0.0.1:{port_base + 5}",
            "settlement": f"http://127.0.0.1:{port_base + 6}",
            "notifications": f"http://127.0.0.1:{port_base + 7}",
        }
        self.apps: list[tuple[str, FastAPI]] = self._build_apps()
        self._servers: list[uvicorn.Server] = []
        self._threads: list[threading.Thread] = []
        self._servers_by_name: dict[str, uvicorn.Server] = {}
        self._threads_by_name: dict[str, threading.Thread] = {}

    def _build_apps(self) -> list[tuple[str, FastAPI]]:
        db = self.data_dir
        urls = self.service_urls
        return [
            (
                "gateway",
                create_gateway_app(
                    urls["order"],
                    urls["tracking"],
                    urls["settlement"],
                    urls["documents"],
                ),
            ),
            (
                "order",
                create_order_app(
                    db / "order.sqlite3",
                    self.broker,
                    urls["routing"],
                    urls["dispatch"],
                    urls["documents"],
                ),
            ),
            ("routing", create_routing_app(db / "routing.sqlite3", self.broker)),
            ("dispatch", create_dispatch_app(db / "dispatch.sqlite3", self.broker)),
            ("documents", create_document_app(db / "documents.sqlite3", self.broker)),
            (
                "tracking",
                create_tracking_app(db / "tracking.sqlite3", self.broker, urls["order"]),
            ),
            (
                "settlement",
                create_settlement_app(
                    db / "settlement.sqlite3", self.broker, urls["order"]
                ),
            ),
            ("notifications", create_notification_app(db / "notifications.sqlite3", self.broker)),
        ]

    @property
    def gateway_url(self) -> str:
        return self.service_urls["gateway"]

    def _make_server(self, service_name: str, app: FastAPI) -> uvicorn.Server:
        config = uvicorn.Config(
            app,
            host=(
                os.environ.get("FREIGHT_GATEWAY_HOST", "127.0.0.1")
                if service_name == "gateway"
                else "127.0.0.1"
            ),
            port=self.port_base + list(self.service_urls).index(service_name),
            log_level="warning",
            access_log=False,
        )
        return uvicorn.Server(config)

    def _launch_server(self, service_name: str, server: uvicorn.Server) -> threading.Thread:
        thread = threading.Thread(
            target=server.run, name=f"{service_name}-http", daemon=True
        )
        self._servers.append(server)
        self._threads.append(thread)
        self._servers_by_name[service_name] = server
        self._threads_by_name[service_name] = thread
        thread.start()
        return thread

    def start(self, timeout: float = 10) -> None:
        self.broker.start()
        for service_name, app in self.apps:
            self._launch_server(service_name, self._make_server(service_name, app))

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if all(server.started for server in self._servers):
                return
            if any(not thread.is_alive() for thread in self._threads):
                self.stop()
                raise RuntimeError("One or more microservices failed to start.")
            time.sleep(0.05)
        self.stop()
        raise TimeoutError("Microservice startup timed out.")

    def stop_service(self, service_name: str) -> None:
        """Stop one service to simulate a failure in integration tests."""
        server = self._servers_by_name[service_name]
        server.should_exit = True
        self._threads_by_name[service_name].join(timeout=5)

    def start_service(self, service_name: str, timeout: float = 10) -> None:
        """Restart a service previously stopped with ``stop_service``."""
        thread = self._threads_by_name.get(service_name)
        if thread and thread.is_alive():
            return
        app = dict(self.apps)[service_name]
        new_thread = self._launch_server(
            service_name, self._make_server(service_name, app)
        )
        server = self._servers_by_name[service_name]
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if server.started:
                return
            if not new_thread.is_alive():
                raise RuntimeError(f"Service {service_name} failed to restart.")
            time.sleep(0.05)
        raise TimeoutError(f"Service {service_name} restart timed out.")

    def stop(self) -> None:
        for server in self._servers:
            server.should_exit = True
        for thread in self._threads:
            thread.join(timeout=3)
        self.broker.stop()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    port_base = int(os.environ.get("FREIGHT_PORT_BASE", "8000"))
    runtime = Runtime(port_base=port_base)
    runtime.start()
    print(f"API Gateway: {runtime.gateway_url}")
    print(f"Gateway OpenAPI UI: {runtime.gateway_url}/docs")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping freight services...")
    finally:
        runtime.stop()


if __name__ == "__main__":
    main()
