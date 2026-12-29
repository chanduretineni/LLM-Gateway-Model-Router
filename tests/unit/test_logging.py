"""Unit tests for structured logging, contextvars, and sensitive key scrubbing."""

from __future__ import annotations

import io
import json
import logging

import structlog

from llmgw.shared.logging import (
    bind_request_context,
    clear_request_context,
    configure_logging,
    get_request_id,
    get_tenant_id,
    scrub_sensitive_keys,
)


def test_contextvars_binding() -> None:
    """Test binding and clearing of request context variables."""
    clear_request_context()
    assert get_request_id() is None
    assert get_tenant_id() is None

    bind_request_context(request_id="req_123", tenant_id="tenant_abc")
    assert get_request_id() == "req_123"
    assert get_tenant_id() == "tenant_abc"

    clear_request_context()
    assert get_request_id() is None
    assert get_tenant_id() is None


def test_scrub_sensitive_keys_processor() -> None:
    """Test that sensitive keys are dropped while safe keys and context are preserved."""
    bind_request_context(request_id="req_999", tenant_id="tenant_xyz")

    event_dict = {
        "event": "upstream_call_completed",
        "provider": "mock-a",
        "model": "mock-fast",
        "status": 200,
        "prompt": "Super secret prompt text with PII",
        "messages": [{"role": "user", "content": "secret user message"}],
        "content": "Secret assistant response",
        "authorization": "Bearer sk-secret-token",
        "Authorization": "Bearer sk-uppercase-secret",
    }

    processed = scrub_sensitive_keys(None, "info", event_dict)

    # Assert sensitive keys are removed
    assert "prompt" not in processed
    assert "messages" not in processed
    assert "content" not in processed
    assert "authorization" not in processed
    assert "Authorization" not in processed

    # Assert safe metadata is kept
    assert processed["event"] == "upstream_call_completed"
    assert processed["provider"] == "mock-a"
    assert processed["model"] == "mock-fast"
    assert processed["status"] == 200

    # Assert context variables are injected
    assert processed["request_id"] == "req_999"
    assert processed["tenant_id"] == "tenant_xyz"

    clear_request_context()


def test_structured_json_logging_output() -> None:
    """Test end-to-end structured logging with JSON formatting and scrubbing."""
    log_capture = io.StringIO()

    # Configure logging and attach capture stream
    configure_logging(log_level="INFO", json_format=True)
    root_logger = logging.getLogger()
    handler = logging.StreamHandler(log_capture)
    if root_logger.handlers and root_logger.handlers[0].formatter:
        handler.setFormatter(root_logger.handlers[0].formatter)
    root_logger.handlers = [handler]

    bind_request_context(request_id="req_test_001", tenant_id="tenant_test_456")

    logger = structlog.get_logger("test_logger")
    logger.info(
        "request_processed",
        provider="openai",
        model="gpt-4o",
        prompt="Confidential prompt",
        authorization="Bearer secret",
        tokens=150,
    )

    output = log_capture.getvalue().strip()
    assert output, "Expected log output to be produced"

    data = json.loads(output)
    assert data["event"] == "request_processed"
    assert data["provider"] == "openai"
    assert data["model"] == "gpt-4o"
    assert data["tokens"] == 150
    assert data["request_id"] == "req_test_001"
    assert data["tenant_id"] == "tenant_test_456"

    # Verify sensitive data is scrubbed
    assert "prompt" not in data
    assert "authorization" not in data

    clear_request_context()
