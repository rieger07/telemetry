#!/usr/bin/env python3
"""Minimal anonymous game telemetry HTTP service."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import http.server
import json
import math
import os
from pathlib import Path
import signal
import sqlite3
import sys
import threading
from typing import Any
from urllib.parse import urlsplit

MAX_PAYLOAD_BYTES = 2048
ALLOWED_FIELDS = frozenset({"game", "session_id", "event", "elapsed_sec", "meta"})
REQUIRED_FIELDS = frozenset({"game", "session_id", "event", "elapsed_sec"})
MAX_GAME_LEN = 64
MAX_SESSION_ID_LEN = 128
MAX_EVENT_LEN = 64
MAX_META_BYTES = 1536

CORS_ALLOW_ORIGIN = "*"
CORS_ALLOW_METHODS = "POST, OPTIONS"
CORS_ALLOW_HEADERS = "Content-Type"
CORS_MAX_AGE = "86400"

ALLOWED_CONTENT_TYPES = frozenset({"application/json", "text/plain"})
SOCKET_TIMEOUT_SEC = 10.0
MAX_WORKERS = 16
MAX_CHUNK_LINE_BYTES = 1024


class PayloadError(Exception):
    """Validation or request-framing error mapped to an HTTP status."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


def _reject_json_constant(value: str) -> Any:
    raise PayloadError(400, f"Invalid JSON constant: {value}")


def _validate_string_field(data: dict[str, Any], name: str, max_len: int) -> str:
    value = data.get(name)
    if not isinstance(value, str):
        raise PayloadError(400, f"Field '{name}' must be a string")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise PayloadError(400, f"Field '{name}' must not contain control characters")
    stripped = value.strip()
    if not stripped:
        raise PayloadError(400, f"Field '{name}' must not be empty")
    if len(stripped) > max_len:
        raise PayloadError(400, f"Field '{name}' exceeds {max_len} characters")
    return stripped


def validate_payload(raw_bytes: bytes) -> dict[str, Any]:
    """Validate raw request bytes against the telemetry event schema."""
    if len(raw_bytes) > MAX_PAYLOAD_BYTES:
        raise PayloadError(413, f"Payload exceeds {MAX_PAYLOAD_BYTES} bytes")

    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PayloadError(400, "Payload must be valid UTF-8") from exc

    try:
        parsed = json.loads(text, parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        raise PayloadError(400, "Payload must be valid JSON") from exc

    if not isinstance(parsed, dict):
        raise PayloadError(400, "JSON root must be an object")

    keys = set(parsed.keys())
    unknown = keys - ALLOWED_FIELDS
    if unknown:
        unknown_list = ", ".join(sorted(unknown))
        raise PayloadError(400, f"Unknown field(s): {unknown_list}")

    missing = REQUIRED_FIELDS - keys
    if missing:
        missing_list = ", ".join(sorted(missing))
        raise PayloadError(400, f"Missing required field(s): {missing_list}")

    game = _validate_string_field(parsed, "game", MAX_GAME_LEN)
    session_id = _validate_string_field(parsed, "session_id", MAX_SESSION_ID_LEN)
    event = _validate_string_field(parsed, "event", MAX_EVENT_LEN)

    elapsed_raw = parsed["elapsed_sec"]
    if isinstance(elapsed_raw, bool) or not isinstance(elapsed_raw, (int, float)):
        raise PayloadError(400, "Field 'elapsed_sec' must be a number")
    elapsed_sec = float(elapsed_raw)
    if not math.isfinite(elapsed_sec) or elapsed_sec < 0:
        raise PayloadError(400, "Field 'elapsed_sec' must be a finite number >= 0")

    meta_raw = parsed.get("meta")
    meta_json: str | None = None
    if meta_raw is not None:
        if not isinstance(meta_raw, dict):
            raise PayloadError(400, "Field 'meta' must be an object or null")
        try:
            meta_json = json.dumps(
                meta_raw,
                separators=(",", ":"),
                allow_nan=False,
                ensure_ascii=False,
            )
        except (TypeError, ValueError) as exc:
            raise PayloadError(400, "Field 'meta' is not serializable JSON") from exc
        if len(meta_json.encode("utf-8")) > MAX_META_BYTES:
            raise PayloadError(400, f"Field 'meta' exceeds {MAX_META_BYTES} bytes")

    return {
        "game": game,
        "session_id": session_id,
        "event": event,
        "elapsed_sec": elapsed_sec,
        "meta_json": meta_json,
    }


class TelemetryStore:
    """Thread-safe SQLite3 WAL store for anonymous telemetry events."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False, timeout=5.0)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute("PRAGMA temp_store=MEMORY")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    game TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    event TEXT NOT NULL,
                    elapsed_sec REAL NOT NULL,
                    meta TEXT
                )
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_events_game_session
                ON events (game, session_id, elapsed_sec)
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_events_game_event
                ON events (game, event, session_id)
                """
            )
            self._conn.commit()

    def insert_event(
        self,
        game: str,
        session_id: str,
        event: str,
        elapsed_sec: float,
        meta_json: str | None,
    ) -> str:
        """Insert a telemetry event with a UTC ISO-8601 timestamp."""
        ts = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO events (ts, game, session_id, event, elapsed_sec, meta)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (ts, game, session_id, event, elapsed_sec, meta_json),
            )
            self._conn.commit()
        return ts

    def check_health(self) -> bool:
        """Return True when the SQLite database responds to a simple query."""
        try:
            with self._lock:
                self._conn.execute("SELECT 1").fetchone()
            return True
        except sqlite3.Error:
            return False

    def close(self) -> None:
        """Close the SQLite connection."""
        with self._lock:
            self._conn.close()


class PooledHTTPServer(http.server.HTTPServer):
    """Bounded thread-pool HTTP server that never logs client IPs."""

    allow_reuse_address = True
    request_queue_size = 64

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[http.server.BaseHTTPRequestHandler],
        store: TelemetryStore,
        max_workers: int = MAX_WORKERS,
    ) -> None:
        self.store = store
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        super().__init__(server_address, handler_class)

    def _process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)

    def process_request(self, request: Any, client_address: Any) -> None:
        self._executor.submit(self._process_request_thread, request, client_address)

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc_type, exc_val, _ = sys.exc_info()
        if exc_type is not None:
            sys.stderr.write(f"Request error: {exc_type.__name__}: {exc_val}\n")
            sys.stderr.flush()

    def server_close(self) -> None:
        self._executor.shutdown(wait=True)
        super().server_close()


class TelemetryHandler(http.server.BaseHTTPRequestHandler):
    """HTTP request handler for /event and /health without IP logging."""

    server_version = "telemetry"
    sys_version = ""
    server: PooledHTTPServer  # type: ignore[assignment]

    def setup(self) -> None:
        self.request.settimeout(SOCKET_TIMEOUT_SEC)
        super().setup()

    def log_message(self, format: str, *args: Any) -> None:
        # Intentionally suppressed so client IP addresses are never logged.
        return

    def _get_path(self) -> str:
        return urlsplit(self.path).path

    def _send_cors_headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", CORS_ALLOW_ORIGIN)

    def _send_json(
        self,
        status: int,
        payload: dict[str, Any],
        *,
        cors: bool = False,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if cors:
            self._send_cors_headers()
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_cors_preflight(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", CORS_ALLOW_ORIGIN)
        self.send_header("Access-Control-Allow-Methods", CORS_ALLOW_METHODS)
        self.send_header("Access-Control-Allow-Headers", CORS_ALLOW_HEADERS)
        self.send_header("Access-Control-Max-Age", CORS_MAX_AGE)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _read_exact(self, length: int) -> bytes:
        chunks: list[bytes] = []
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(remaining)
            if not chunk:
                raise PayloadError(400, "Incomplete request body")
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_chunked(self) -> bytes:
        data = bytearray()
        while True:
            size_line = self.rfile.readline(MAX_CHUNK_LINE_BYTES + 1)
            if not size_line or len(size_line) > MAX_CHUNK_LINE_BYTES:
                raise PayloadError(400, "Invalid chunk size line")
            if not size_line.endswith(b"\n"):
                raise PayloadError(400, "Malformed chunk size line")
            size_token = size_line.split(b";", 1)[0].strip()
            try:
                chunk_size = int(size_token, 16)
            except ValueError as exc:
                raise PayloadError(400, "Invalid chunk size") from exc
            if chunk_size < 0:
                raise PayloadError(400, "Invalid negative chunk size")
            if chunk_size == 0:
                # Consume trailing headers up to the terminating empty line.
                while True:
                    trailer = self.rfile.readline(MAX_CHUNK_LINE_BYTES + 1)
                    if not trailer or len(trailer) > MAX_CHUNK_LINE_BYTES:
                        raise PayloadError(400, "Invalid chunk trailer")
                    if trailer in (b"\r\n", b"\n"):
                        return bytes(data)
            if len(data) + chunk_size > MAX_PAYLOAD_BYTES:
                raise PayloadError(413, f"Payload exceeds {MAX_PAYLOAD_BYTES} bytes")
            data.extend(self._read_exact(chunk_size))
            ending = self.rfile.readline(4)
            if ending not in (b"\r\n", b"\n"):
                raise PayloadError(400, "Malformed chunk terminator")

    def _read_body(self) -> bytes:
        transfer_encoding = self.headers.get("Transfer-Encoding")
        content_length = self.headers.get("Content-Length")

        if transfer_encoding is not None and content_length is not None:
            raise PayloadError(
                400, "Cannot specify both Transfer-Encoding and Content-Length"
            )

        if transfer_encoding is not None:
            encodings = [
                part.strip().lower()
                for part in transfer_encoding.split(",")
                if part.strip()
            ]
            if encodings != ["chunked"]:
                raise PayloadError(400, "Unsupported Transfer-Encoding")
            return self._read_chunked()

        if content_length is None:
            raise PayloadError(411, "Content-Length header is required")

        stripped = content_length.strip()
        if not stripped.isdigit():
            raise PayloadError(400, "Invalid Content-Length header")
        length = int(stripped)
        if length > MAX_PAYLOAD_BYTES:
            raise PayloadError(413, f"Payload exceeds {MAX_PAYLOAD_BYTES} bytes")
        return self._read_exact(length)

    def _handle_unsupported_method(self) -> None:
        path = self._get_path()
        if path == "/event":
            self._send_json(
                405,
                {"error": "Method not allowed"},
                cors=True,
                extra_headers={"Allow": "POST, OPTIONS"},
            )
            return
        if path == "/health":
            self._send_json(
                405,
                {"error": "Method not allowed"},
                extra_headers={"Allow": "GET"},
            )
            return
        self._send_json(404, {"error": "Not found"})

    def do_OPTIONS(self) -> None:  # noqa: N802
        if self._get_path() == "/event":
            self._send_cors_preflight()
            return
        self._send_json(404, {"error": "Not found"})

    def do_GET(self) -> None:  # noqa: N802
        path = self._get_path()
        if path == "/health":
            if self.server.store.check_health():
                self._send_json(200, {"status": "ok"})
            else:
                self._send_json(503, {"status": "error"})
            return
        if path == "/event":
            self._send_json(
                405,
                {"error": "Method not allowed"},
                cors=True,
                extra_headers={"Allow": "POST, OPTIONS"},
            )
            return
        self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = self._get_path()
        if path == "/health":
            self._send_json(
                405,
                {"error": "Method not allowed"},
                extra_headers={"Allow": "GET"},
            )
            return
        if path != "/event":
            self._send_json(404, {"error": "Not found"})
            return

        content_type = self.headers.get("Content-Type")
        if content_type is not None:
            media_type = content_type.split(";", 1)[0].strip().lower()
            if media_type not in ALLOWED_CONTENT_TYPES:
                self._send_json(
                    415,
                    {"error": "Unsupported Content-Type"},
                    cors=True,
                )
                return

        try:
            raw_body = self._read_body()
            event = validate_payload(raw_body)
            self.server.store.insert_event(
                game=event["game"],
                session_id=event["session_id"],
                event=event["event"],
                elapsed_sec=event["elapsed_sec"],
                meta_json=event["meta_json"],
            )
        except PayloadError as exc:
            self._send_json(exc.status, {"error": exc.message}, cors=True)
            return
        except sqlite3.Error as exc:
            sys.stderr.write(f"Database error: {type(exc).__name__}: {exc}\n")
            sys.stderr.flush()
            self._send_json(500, {"error": "Database error"}, cors=True)
            return

        self._send_json(201, {"status": "ok"}, cors=True)

    def do_PUT(self) -> None:  # noqa: N802
        self._handle_unsupported_method()

    def do_DELETE(self) -> None:  # noqa: N802
        self._handle_unsupported_method()

    def do_PATCH(self) -> None:  # noqa: N802
        self._handle_unsupported_method()

    def do_HEAD(self) -> None:  # noqa: N802
        self._handle_unsupported_method()


def run_server(host: str, port: int, db_path: str) -> None:
    """Start the telemetry server and block until SIGINT or SIGTERM."""
    store = TelemetryStore(db_path)
    server = PooledHTTPServer((host, port), TelemetryHandler, store)
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.5},
        daemon=True,
    )
    thread.start()
    sys.stderr.write(f"Telemetry service listening on {host}:{port}\n")
    sys.stderr.flush()

    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=0.5)
    finally:
        server.shutdown()
        thread.join(timeout=5.0)
        server.server_close()
        store.close()


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    db_path = os.environ.get("TELEMETRY_DB_PATH", "/data/telemetry.db")
    run_server(host, port, db_path)


if __name__ == "__main__":
    main()
