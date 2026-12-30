"""Pure ASGI middleware stack (``__call__(scope, receive, send)`` only, §10.1)."""

from __future__ import annotations

from starlette.types import ASGIApp

from llmgw.gateway.asgi.access_log import AccessLogMiddleware
from llmgw.gateway.asgi.auth import Authenticator, AuthMiddleware
from llmgw.gateway.asgi.request_context import RequestContextMiddleware


def build_asgi_stack(app: ASGIApp, authenticator: Authenticator) -> ASGIApp:
    """Wrap ``app``: RequestContext (outermost) -> Auth -> AccessLog -> ``app``."""
    return RequestContextMiddleware(AuthMiddleware(AccessLogMiddleware(app), authenticator))
