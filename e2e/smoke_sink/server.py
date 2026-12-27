"""Cloud Run HTTP stub sink built on e2e/src/retcon_e2e/payment_server.py.

Listens on 0.0.0.0:${PORT:-8080} and exposes:
  - GET  /health    -> 200 {"status": "ok"}
  - GET  /requests  -> 200 {"requests": [...], "count": N} (optional ?idempotency_key=...)
  - POST /clear     -> 200 {"status": "cleared"}
  - POST /*         -> records PaymentRequest + Bearer auth presence and returns 200 accepted
"""

from __future__ import annotations

import json
import os
import signal
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

try:
    from retcon_e2e.payment_server import PaymentRequest
except ImportError:  # pragma: no cover - slim container layout
    from payment_server import PaymentRequest  # type: ignore[import-not-found,no-redef]

MAX_RECORDED_REQUESTS = 2000


@dataclass(frozen=True)
class RecordedSinkRequest:
    request: PaymentRequest
    duplicate: bool
    authorization_present: bool
    authorization_scheme: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "received_at": self.request.received_at,
            "path": self.request.path,
            "idempotency_key": self.request.idempotency_key,
            "duplicate": self.duplicate,
            "authorization_present": self.authorization_present,
            "authorization_scheme": self.authorization_scheme,
            "body": self.request.body,
        }


class SmokeSinkStore:
    """Thread-safe bounded in-memory request recorder for the deployed smoke sink."""

    def __init__(self, max_items: int = MAX_RECORDED_REQUESTS) -> None:
        self._lock = threading.Lock()
        self._max_items = max_items
        self._records: list[RecordedSinkRequest] = []
        self._seen_keys: set[str] = set()

    def record(
        self,
        *,
        path: str,
        idempotency_key: str | None,
        headers: dict[str, str],
        body: Any,
    ) -> RecordedSinkRequest:
        auth_present, auth_scheme = _inspect_authorization(headers)
        req = PaymentRequest(
            received_at=time.time(),
            path=path,
            idempotency_key=idempotency_key,
            headers={k: v for k, v in headers.items() if not _is_sensitive_header(k)},
            body=body,
        )
        with self._lock:
            duplicate = bool(idempotency_key and idempotency_key in self._seen_keys)
            if idempotency_key:
                self._seen_keys.add(idempotency_key)
            rec = RecordedSinkRequest(
                request=req,
                duplicate=duplicate,
                authorization_present=auth_present,
                authorization_scheme=auth_scheme,
            )
            self._records.append(rec)
            if len(self._records) > self._max_items:
                self._records = self._records[-self._max_items :]
        return rec

    def list_records(self, idempotency_key: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._records)
        if idempotency_key:
            items = [r for r in items if r.request.idempotency_key == idempotency_key]
        return [r.to_dict() for r in items]

    def clear(self) -> None:
        with self._lock:
            self._records.clear()
            self._seen_keys.clear()


def _is_sensitive_header(name: str) -> bool:
    low = name.lower()
    return low in ("authorization", "x-serverless-authorization", "proxy-authorization", "cookie")


def _inspect_authorization(headers: dict[str, str]) -> tuple[bool, str | None]:
    for key in ("Authorization", "X-Serverless-Authorization"):
        for hk, hv in headers.items():
            if hk.lower() != key.lower():
                continue
            val = hv.strip()
            if not val:
                continue
            parts = val.split(None, 1)
            if len(parts) == 2 and parts[1].strip():
                return True, parts[0]
            return True, None
    return False, None


def create_server(
    host: str = "0.0.0.0",
    port: int = 8080,
    store: SmokeSinkStore | None = None,
) -> ThreadingHTTPServer:
    sink_store = store or SmokeSinkStore()

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._send_json(200, {"status": "ok"})
                return
            if parsed.path == "/requests":
                qs = parse_qs(parsed.query)
                idem = qs.get("idempotency_key", [None])[0]
                records = sink_store.list_records(idempotency_key=idem)
                self._send_json(200, {"requests": records, "count": len(records)})
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/clear":
                sink_store.clear()
                self._send_json(200, {"status": "cleared"})
                return

            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b""
            try:
                body: Any = json.loads(raw.decode("utf-8")) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                body = raw.decode("utf-8", errors="replace")

            idem_key = self.headers.get("Idempotency-Key")
            headers_dict = {k: v for k, v in self.headers.items()}
            rec = sink_store.record(
                path=parsed.path,
                idempotency_key=idem_key,
                headers=headers_dict,
                body=body,
            )
            self._send_json(
                200,
                {
                    "status": "accepted",
                    "idempotency_key": idem_key,
                    "duplicate": rec.duplicate,
                    "authorization_present": rec.authorization_present,
                },
            )

        def log_message(self, format: str, *args: Any) -> None:
            del format, args

    return ThreadingHTTPServer((host, port), _Handler)


def main() -> None:
    port = int(os.environ.get("PORT", "8080"))
    host = os.environ.get("HOST", "0.0.0.0")
    server = create_server(host=host, port=port)

    def _shutdown(signum: int, _frame: Any) -> None:
        del signum
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
