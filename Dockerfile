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

ARG PRELOAD_EMBEDDING_MODEL=true
ENV PRELOAD_EMBEDDING_MODEL=${PRELOAD_EMBEDDING_MODEL} \
    FASTEMBED_CACHE_PATH=/opt/fastembed \
    PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /app --shell /usr/sbin/nologin app \
    && mkdir -p /opt/fastembed \
    && chown -R app:app /opt/fastembed

WORKDIR /app
COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --chown=app:app config ./config
COPY --chown=app:app migrations ./migrations
COPY --chown=app:app alembic.ini ./alembic.ini

USER app
RUN if [ "$PRELOAD_EMBEDDING_MODEL" = "true" ]; then \
        python -c "from fastembed import TextEmbedding; TextEmbedding(model_name='BAAI/bge-small-en-v1.5', cache_dir='/opt/fastembed')"; \
    fi

EXPOSE 8000

CMD ["uvicorn", "llmgw.gateway.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
