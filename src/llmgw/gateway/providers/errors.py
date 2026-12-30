"""Provider error taxonomy (§4.5 classification).

Every class exposes ``counts_toward_breaker`` (does it feed the circuit breaker as a failure?)
and ``fallback_allowed`` (may the orchestrator try the next hop?). ``str(exc)`` never contains
prompt text; upstream-supplied detail lives in explicit attributes.
"""

from __future__ import annotations

from typing import ClassVar


class ProviderError(Exception):
    """Base class for all adapter errors."""

    counts_toward_breaker: ClassVar[bool] = False
    fallback_allowed: ClassVar[bool] = False


class ConnectTimeoutError(ProviderError):
    counts_toward_breaker: ClassVar[bool] = True
    fallback_allowed: ClassVar[bool] = True


class TTFTTimeoutError(ProviderError):
    """No response headers / first chunk within the hop's TTFT budget."""

    counts_toward_breaker: ClassVar[bool] = True
    fallback_allowed: ClassVar[bool] = True


class UpstreamNetworkError(ProviderError):
    """Connection refused/reset or other transport failure."""

    counts_toward_breaker: ClassVar[bool] = True
    fallback_allowed: ClassVar[bool] = True


class UpstreamStatusError(ProviderError):
    """Upstream 429 / 5xx (also malformed 2xx bodies, reported as 502)."""

    counts_toward_breaker: ClassVar[bool] = True
    fallback_allowed: ClassVar[bool] = True

    def __init__(self, status: int, retry_after: float | None = None) -> None:
        super().__init__(f"upstream returned HTTP {status}")
        self.status = status
        self.retry_after = retry_after


class StreamInterruptedError(ProviderError):
    """Stream ended or stalled without a terminating chunk."""

    counts_toward_breaker: ClassVar[bool] = True
    fallback_allowed: ClassVar[bool] = True


class ClientRequestError(ProviderError):
    """Upstream rejected the request itself (400-class). Neutral; returned to the client."""

    counts_toward_breaker: ClassVar[bool] = False
    fallback_allowed: ClassVar[bool] = False

    def __init__(
        self,
        status: int = 400,
        detail: str = "",
        *,
        code: str = "invalid_request_error",
    ) -> None:
        super().__init__(f"upstream rejected the request (HTTP {status})")
        self.status = status
        self.detail = detail
        self.code = code


class UnsupportedFeatureError(ClientRequestError):
    """The chosen provider cannot serve this request shape (e.g. tools on Anthropic/Gemini)."""

    def __init__(self, detail: str) -> None:
        super().__init__(400, detail, code="unsupported_feature")


class ProviderAuthError(ProviderError):
    """Upstream 401/403: our credentials are bad. Fall back, but do not trip the breaker."""

    counts_toward_breaker: ClassVar[bool] = False
    fallback_allowed: ClassVar[bool] = True

    def __init__(self, status: int) -> None:
        super().__init__(f"upstream rejected credentials (HTTP {status})")
        self.status = status
