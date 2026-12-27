FROM python:3.15-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TELEMETRY_DB_PATH=/data/telemetry.db \
    HOST=0.0.0.0 \
    PORT=8000

RUN groupadd --gid 10001 telemetry \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin telemetry \
    && mkdir -p /app /data \
    && chown telemetry:telemetry /app /data

WORKDIR /app
COPY --chown=telemetry:telemetry app.py stats.py /app/

VOLUME ["/data"]
USER telemetry
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)"]

CMD ["python", "/app/app.py"]
