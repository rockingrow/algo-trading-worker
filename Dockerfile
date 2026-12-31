FROM ghcr.io/astral-sh/uv:0.12.5 AS uv
FROM python:3.12-slim AS base
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-install-project --no-dev --no-cache
COPY worker/ worker/
COPY scripts/config.py scripts/
ENV PATH="/app/.venv/bin:$PATH" PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    DB_FILE=/data/worker_data.sqlite
RUN groupadd -g 10001 worker && useradd -u 10001 -g worker -M worker \
    && mkdir -p /app/config /app/configs /data && chown worker:worker /data
FROM base AS test
RUN uv sync --locked --no-install-project --dev --no-cache
COPY tests/ tests/
COPY scripts/*.py scripts/
COPY config/account.example.toml config/
COPY .env.example ./
COPY configs/*.example.toml configs/
COPY configs/props/*.example.toml configs/props/
COPY examples/nats/ examples/nats/
USER worker
WORKDIR /data
CMD ["python", "-m", "pytest", "/app/tests", "--ignore=/app/tests/gateways/forex/mt5/test_close_detector.py", "-p", "no:cacheprovider", "-ra"]

FROM base AS runtime
USER worker
WORKDIR /data
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD ["python", "-c", "import urllib.request as u; from worker.settings import settings; u.urlopen(f'http://127.0.0.1:{settings.web.port}/readyz', timeout=3).close()"]
CMD ["python", "-m", "worker.main"]
