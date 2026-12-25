"""Fake external payment HTTP server recording every POST and Idempotency-Key."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Self


@dataclass(frozen=True)
class PaymentRequest:
    received_at: float
    path: str
    idempotency_key: str | None
    headers: dict[str, str]
    body: Any


class FakePaymentServer:
    """In-process HTTP server for verifying escrow dispatcher external calls."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._host = host
        self._port = port
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._requests: list[PaymentRequest] = []
        self._seen_keys: set[str] = set()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("FakePaymentServer is not started")
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}/refunds"

    @property
    def base_url(self) -> str:
        if self._server is None:
            raise RuntimeError("FakePaymentServer is not started")
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> None:
        if self._server is not None:
            return
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b""
                try:
                    parsed: Any = json.loads(raw.decode("utf-8")) if raw else {}
                except (UnicodeDecodeError, json.JSONDecodeError):
                    parsed = raw.decode("utf-8", errors="replace")

                idem_key = self.headers.get("Idempotency-Key")
                headers_dict = {k: v for k, v in self.headers.items()}
                req = PaymentRequest(
                    received_at=time.monotonic(),
                    path=self.path,
                    idempotency_key=idem_key,
                    headers=headers_dict,
                    body=parsed,
                )
                with parent._cond:
                    duplicate = bool(idem_key and idem_key in parent._seen_keys)
                    if idem_key:
                        parent._seen_keys.add(idem_key)
                    parent._requests.append(req)
                    parent._cond.notify_all()

                resp_bytes = json.dumps(
                    {
                        "status": "accepted",
                        "idempotency_key": idem_key,
                        "duplicate": duplicate,
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp_bytes)))
                self.end_headers()
                self.wfile.write(resp_bytes)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = ThreadingHTTPServer((self._host, self._port), _Handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="fake-payment-server",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(self, *args: object) -> None:
        self.stop()

    def requests(self) -> list[PaymentRequest]:
        with self._lock:
            return list(self._requests)

    def idempotency_keys(self) -> list[str]:
        with self._lock:
            return [r.idempotency_key for r in self._requests if r.idempotency_key is not None]

    def wait_for_key(self, idempotency_key: str, timeout: float = 20.0) -> PaymentRequest:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for req in self._requests:
                    if req.idempotency_key == idempotency_key:
                        return req
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    seen = [r.idempotency_key for r in self._requests]
                    raise TimeoutError(
                        f"Timed out after {timeout}s waiting for Idempotency-Key "
                        f"{idempotency_key!r} (seen={seen})"
                    )
                self._cond.wait(timeout=min(remaining, 0.5))

    def clear(self) -> None:
        with self._lock:
            self._requests.clear()
            self._seen_keys.clear()
