# Anonymous Game Telemetry Service

Minimal, zero-dependency Python + SQLite3 (WAL mode) telemetry service designed for a 1-CPU, 1-GB RAM Ubuntu VPS running rootless Docker behind Nginx Proxy Manager.

## Files

- [app.py](app.py): HTTP server (`POST /event`, `OPTIONS /event`, `GET /health`) with no client IP logging.
- [stats.py](stats.py): CLI script for per-game sessions, durations, and milestone funnels.
- [Dockerfile](Dockerfile): `python:3.15-slim` image running as non-root user `telemetry` (`UID/GID 10001`).
- [docker-compose.yml](docker-compose.yml): Hardened Compose file using a named volume (`telemetry_data`) for rootless Docker compatibility.

## Start with Rootless Docker

```bash
docker compose up -d --build
```

Check health:

```bash
curl -i http://127.0.0.1:8000/health
```

## Nginx Proxy Manager Setup

1. Create a Proxy Host for your telemetry domain (for example `telemetry.example.com`).
2. Set Forward Scheme to `http`, Forward Hostname/IP to `127.0.0.1` (or `telemetry` if attached to NPM's external Docker network), and Forward Port to `8000`.
3. Enable SSL with Let's Encrypt.
4. Do not enable client IP access logs if you want zero IP storage at the proxy layer too.

## Run Stats

```bash
docker exec telemetry python /app/stats.py
```

Optional flags:

```bash
docker exec telemetry python /app/stats.py --game my-game
docker exec telemetry python /app/stats.py --json
docker exec telemetry python /app/stats.py --milestones session_start,act_2,act_3,singularity
```

## Event Payload

`POST /event` accepts JSON up to `2048` bytes:

- `game` (required string, 1–64 chars, no control chars)
- `session_id` (required string, 1–128 chars, no control chars)
- `event` (required string, 1–64 chars, no control chars)
- `elapsed_sec` (required finite number >= 0, not boolean)
- `meta` (optional JSON object or `null`, <= `1536` UTF-8 bytes compact)

## itch.io WebGL `fetch()` Example

```javascript
fetch("https://telemetry.example.com/event", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({
    game: "ironclad",
    session_id: crypto.randomUUID(),
    event: "session_start",
    elapsed_sec: 0,
    meta: { build: "1.0.0" }
  })
}).catch(() => {});
```
