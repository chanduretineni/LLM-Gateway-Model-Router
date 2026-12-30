# syntax=docker/dockerfile:1
# One image reused by gateway, telemetry-consumer, mock-* and migrate via `command:` overrides.

FROM python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Dependencies first (cached unless pyproject.toml / uv.lock change).
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project --no-editable

# Then the project itself (installed non-editable so .venv is self-contained).
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable


FROM python:3.12-slim AS runtime

# Baking the fastembed model into the image is implemented in P2-T04.
ARG PRELOAD_EMBEDDING_MODEL=false
ENV PRELOAD_EMBEDDING_MODEL=${PRELOAD_EMBEDDING_MODEL} \
    PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /app --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --chown=app:app config ./config
COPY --chown=app:app migrations ./migrations
COPY --chown=app:app alembic.ini ./alembic.ini

USER app
EXPOSE 8000

CMD ["uvicorn", "llmgw.gateway.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
