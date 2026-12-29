"""Structured JSON logging with request context and sensitive data scrubbing."""

from __future__ import annotations

import contextvars
import logging
import sys
from collections.abc import MutableMapping
from typing import Any

import structlog

_request_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "request_id", default=None
)
_tenant_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "tenant_id", default=None
)

SENSITIVE_KEYS: frozenset[str] = frozenset({"messages", "prompt", "content", "authorization"})


def bind_request_context(
    request_id: str | None = None,
    tenant_id: str | None = None,
) -> None:
    """Bind request and tenant IDs to the current execution context."""
    if request_id is not None:
        _request_id_var.set(request_id)
        structlog.contextvars.bind_contextvars(request_id=request_id)
    if tenant_id is not None:
        _tenant_id_var.set(tenant_id)
        structlog.contextvars.bind_contextvars(tenant_id=tenant_id)


def clear_request_context() -> None:
    """Clear request and tenant IDs from the current context."""
    _request_id_var.set(None)
    _tenant_id_var.set(None)
    structlog.contextvars.unbind_contextvars("request_id", "tenant_id")


def get_request_id() -> str | None:
    """Get the active request ID from context."""
    return _request_id_var.get()


def get_tenant_id() -> str | None:
    """Get the active tenant ID from context."""
    return _tenant_id_var.get()


def scrub_sensitive_keys(
    _logger: Any,
    _method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    """Structlog processor that drops sensitive keys (messages, prompt, content, authorization)."""
    keys_to_remove = [k for k in event_dict if k.lower() in SENSITIVE_KEYS]
    for k in keys_to_remove:
        event_dict.pop(k, None)

    req_id = get_request_id()
    if req_id is not None and "request_id" not in event_dict:
        event_dict["request_id"] = req_id

    tenant_id = get_tenant_id()
    if tenant_id is not None and "tenant_id" not in event_dict:
        event_dict["tenant_id"] = tenant_id

    return event_dict


def configure_logging(log_level: str = "INFO", json_format: bool = True) -> None:
    """Configure structlog and standard library logging."""
    level = getattr(logging, log_level.upper(), logging.INFO)

    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        scrub_sensitive_keys,
    ]

    if json_format:
        renderer: structlog.types.Processor = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer()

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.handlers = [handler]
    root_logger.setLevel(level)


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """Get a structured logger instance."""
    return structlog.get_logger(name)  # type: ignore[no-any-return]
