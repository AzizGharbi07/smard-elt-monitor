FROM python:3.12-slim

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src/ ./src/
COPY dbt/ ./dbt/
RUN uv sync --frozen --no-dev && \
    groupadd --system appuser && \
    useradd --system --gid appuser --create-home appuser && \
    chown -R appuser:appuser /app

ENV UV_CACHE_DIR=/tmp/uv-cache
USER appuser

EXPOSE 8000

CMD ["uv", "run", "--no-sync", "uvicorn", "smard_elt.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
