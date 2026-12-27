#!/usr/bin/env python3
"""Unit and integration tests for the anonymous game telemetry service."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import http.client
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest

import app
import stats


class TelemetryServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "telemetry.db"
        self.store = app.TelemetryStore(str(self.db_path))
        self.server = app.PooledHTTPServer(
            ("127.0.0.1", 0),
            app.TelemetryHandler,
            self.store,
        )
        self.port = self.server.server_address[1]
        self._thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self._thread.join(timeout=5.0)
        self.server.server_close()
        self.store.close()
        self._tmpdir.cleanup()

    def _request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            data = resp.read()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, resp_headers, data
        finally:
            conn.close()

    def _post_json(
        self,
        payload: object,
        content_type: str | None = "application/json",
    ) -> tuple[int, dict[str, str], bytes]:
        raw = json.dumps(payload).encode("utf-8")
        headers = {"Content-Length": str(len(raw))}
        if content_type is not None:
            headers["Content-Type"] = content_type
        return self._request("POST", "/event", body=raw, headers=headers)

    def _post_chunked(
        self,
        raw_body: bytes,
        chunk_size: int = 512,
    ) -> tuple[int, dict[str, str], bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.putrequest("POST", "/event")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Transfer-Encoding", "chunked")
            conn.endheaders()
            try:
                for offset in range(0, len(raw_body), chunk_size):
                    chunk = raw_body[offset : offset + chunk_size]
                    conn.send(f"{len(chunk):x}\r\n".encode("ascii"))
                    conn.send(chunk)
                    conn.send(b"\r\n")
                conn.send(b"0\r\n\r\n")
            except (BrokenPipeError, ConnectionResetError):
                # Server may respond 413 and close early once the limit is exceeded.
                pass
            resp = conn.getresponse()
            data = resp.read()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, resp_headers, data
        finally:
            conn.close()

    def test_health_endpoint(self) -> None:
        status, headers, body = self._request("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"status": "ok"})
        self.assertEqual(headers.get("content-type"), "application/json")

    def test_options_event_cors_headers(self) -> None:
        status, headers, body = self._request("OPTIONS", "/event")
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")
        self.assertEqual(headers.get("access-control-allow-origin"), "*")
        self.assertEqual(
            headers.get("access-control-allow-methods"), "POST, OPTIONS"
        )
        self.assertEqual(
            headers.get("access-control-allow-headers"), "Content-Type"
        )

    def test_post_valid_events_and_wal_mode(self) -> None:
        with sqlite3.connect(str(self.db_path)) as conn:
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(str(mode).lower(), "wal")

        cases = [
            (
                {
                    "game": "ironclad",
                    "session_id": "s1",
                    "event": "session_start",
                    "elapsed_sec": 0,
                    "meta": {"build": "1.0.0", "platform": "webgl"},
                },
                "application/json",
            ),
            (
                {
                    "game": "ironclad",
                    "session_id": "s1",
                    "event": "act_2",
                    "elapsed_sec": 125.5,
                },
                "application/json; charset=utf-8",
            ),
            (
                {
                    "game": "ironclad",
                    "session_id": "s2",
                    "event": "session_start",
                    "elapsed_sec": 1.25,
                    "meta": None,
                },
                "text/plain",
            ),
        ]
        for payload, ctype in cases:
            status, headers, body = self._post_json(payload, content_type=ctype)
            self.assertEqual(status, 201, msg=body.decode("utf-8", errors="replace"))
            self.assertEqual(headers.get("access-control-allow-origin"), "*")
            self.assertEqual(json.loads(body), {"status": "ok"})

        with sqlite3.connect(str(self.db_path)) as conn:
            rows = conn.execute(
                "SELECT ts, game, session_id, event, elapsed_sec, meta "
                "FROM events ORDER BY id"
            ).fetchall()

        self.assertEqual(len(rows), 3)
        for ts, *_ in rows:
            self.assertTrue(ts.endswith("Z"), msg=f"Expected UTC Z timestamp, got {ts}")
        self.assertEqual(json.loads(rows[0][5]), {"build": "1.0.0", "platform": "webgl"})
        self.assertIsNone(rows[1][5])
        self.assertEqual(rows[1][4], 125.5)
        self.assertIsNone(rows[2][5])

    def test_payload_size_limit_content_length_and_chunked(self) -> None:
        oversized = json.dumps(
            {
                "game": "ironclad",
                "session_id": "s1",
                "event": "session_start",
                "elapsed_sec": 10,
                "meta": {"pad": "x" * 2100},
            }
        ).encode("utf-8")
        self.assertGreater(len(oversized), app.MAX_PAYLOAD_BYTES)

        status, headers, _ = self._request(
            "POST",
            "/event",
            body=oversized,
            headers={
                "Content-Type": "application/json",
                "Content-Length": str(len(oversized)),
            },
        )
        self.assertEqual(status, 413)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")

        status, headers, _ = self._post_chunked(oversized)
        self.assertEqual(status, 413)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")

        valid = json.dumps(
            {
                "game": "ironclad",
                "session_id": "s-chunk",
                "event": "session_start",
                "elapsed_sec": 5,
            }
        ).encode("utf-8")
        status, headers, _ = self._post_chunked(valid, chunk_size=16)
        self.assertEqual(status, 201)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")

    def test_validation_rejects_bad_payloads(self) -> None:
        raw_bad_bodies = [
            b"{not json",
            b'{"game":"g","session_id":"s","event":"e","elapsed_sec":NaN}',
            b'{"game":"g","session_id":"s","event":"e","elapsed_sec":Infinity}',
            b"[]",
        ]
        for raw in raw_bad_bodies:
            status, headers, _ = self._request(
                "POST",
                "/event",
                body=raw,
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": str(len(raw)),
                },
            )
            self.assertEqual(status, 400, msg=raw)
            self.assertEqual(headers.get("access-control-allow-origin"), "*")

        bad_payloads = [
            {"game": "g", "session_id": "s", "event": "e"},  # missing elapsed_sec
            {
                "game": "g",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": 1,
                "extra": 123,
            },  # unknown field
            {
                "game": "g",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": True,
            },  # bool elapsed_sec
            {
                "game": "g",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": -0.1,
            },  # negative elapsed_sec
            {
                "game": "g",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": 1,
                "meta": ["not", "a", "dict"],
            },  # non-dict meta
            {
                "game": "g\nline",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": 1,
            },  # control character
            {
                "game": "g" * 65,
                "session_id": "s",
                "event": "e",
                "elapsed_sec": 1,
            },  # overlong game
            {
                "game": "g",
                "session_id": "s" * 129,
                "event": "e",
                "elapsed_sec": 1,
            },  # overlong session_id
            {
                "game": "g",
                "session_id": "s",
                "event": "e" * 65,
                "elapsed_sec": 1,
            },  # overlong event
            {
                "game": "   ",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": 1,
            },  # blank after strip
            {
                "game": "g",
                "session_id": "s",
                "event": "e",
                "elapsed_sec": 1,
                "meta": {"pad": "a" * 1600},
            },  # meta exceeds MAX_META_BYTES
        ]
        for payload in bad_payloads:
            status, headers, body = self._post_json(payload)
            self.assertEqual(
                status,
                400,
                msg=f"Expected 400 for {payload!r}, got {status}: {body!r}",
            )
            self.assertEqual(headers.get("access-control-allow-origin"), "*")

    def test_content_type_paths_and_methods(self) -> None:
        status, headers, _ = self._post_json(
            {"game": "g", "session_id": "s", "event": "e", "elapsed_sec": 1},
            content_type="application/xml",
        )
        self.assertEqual(status, 415)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")

        status, _, _ = self._request("GET", "/unknown")
        self.assertEqual(status, 404)

        status, _, _ = self._request("OPTIONS", "/unknown")
        self.assertEqual(status, 404)

        status, _, _ = self._request("GET", "/event")
        self.assertEqual(status, 405)

        status, _, _ = self._request("PUT", "/event")
        self.assertEqual(status, 405)

        status, _, _ = self._request("POST", "/health")
        self.assertEqual(status, 405)

    def test_no_client_ip_logged(self) -> None:
        stdout_buf = io.StringIO()
        stderr_buf = io.StringIO()
        with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
            self._request("GET", "/health")
            self._request("OPTIONS", "/event")
            self._post_json(
                {
                    "game": "ironclad",
                    "session_id": "s-privacy",
                    "event": "session_start",
                    "elapsed_sec": 1,
                }
            )
            self._request("GET", "/missing")
            self.server.handle_error(None, ("127.0.0.1", 54321))
            try:
                raise RuntimeError("boom")
            except RuntimeError:
                self.server.handle_error(None, ("127.0.0.1", 54321))

        combined = stdout_buf.getvalue() + stderr_buf.getvalue()
        self.assertNotIn("127.0.0.1", combined)

    def test_stats_computation_and_cli(self) -> None:
        empty_stats = stats.compute_stats(self.db_path)
        self.assertEqual(empty_stats, [])

        empty_proc = subprocess.run(
            [sys.executable, str(Path(__file__).parent / "stats.py"), "--db", str(self.db_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(empty_proc.returncode, 0)
        self.assertIn("No telemetry events found.", empty_proc.stdout)

        events = [
            ("alpha", "s1", "session_start", 0),
            ("alpha", "s1", "act_2", 60),
            ("alpha", "s1", "act_2", 65),  # duplicate milestone for same session
            ("alpha", "s1", "act_3", 120),
            ("alpha", "s1", "singularity", 300),
            ("alpha", "s2", "session_start", 0),
            ("alpha", "s2", "act_2", 100),
            ("alpha", "s3", "session_start", 0),
            ("alpha", "s3", "heartbeat", 50),
            ("beta", "b1", "session_start", 0),
            ("beta", "b1", "act_2", 40),
        ]
        for game, session_id, event_name, elapsed in events:
            status, _, _ = self._post_json(
                {
                    "game": game,
                    "session_id": session_id,
                    "event": event_name,
                    "elapsed_sec": elapsed,
                }
            )
            self.assertEqual(status, 201)

        computed = stats.compute_stats(self.db_path)
        self.assertEqual([item["game"] for item in computed], ["alpha", "beta"])

        alpha = computed[0]
        self.assertEqual(alpha["unique_sessions"], 3)
        # Session max durations: 300, 100, 50 -> mean 150.0, median 100.0
        self.assertEqual(alpha["avg_duration_sec"], 150.0)
        self.assertEqual(alpha["median_duration_sec"], 100.0)
        self.assertEqual(
            alpha["funnel"],
            {"session_start": 3, "act_2": 2, "act_3": 1, "singularity": 1},
        )

        stats_script = str(Path(__file__).parent / "stats.py")
        text_proc = subprocess.run(
            [sys.executable, stats_script, "--db", str(self.db_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(text_proc.returncode, 0)
        self.assertIn("Game: alpha", text_proc.stdout)
        self.assertIn("Game: beta", text_proc.stdout)
        self.assertIn("singularity", text_proc.stdout)

        json_proc = subprocess.run(
            [
                sys.executable,
                stats_script,
                "--db",
                str(self.db_path),
                "--game",
                "alpha",
                "--json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(json_proc.returncode, 0)
        parsed = json.loads(json_proc.stdout)
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["game"], "alpha")
        self.assertEqual(parsed[0]["unique_sessions"], 3)


if __name__ == "__main__":
    unittest.main()
