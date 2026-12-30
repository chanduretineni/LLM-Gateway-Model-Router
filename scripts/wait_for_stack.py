"""Wait until the local compose stack's services accept connections.

Usage: uv run python scripts/wait_for_stack.py --services postgres,redis,qdrant,redpanda
Exit code 0 when every service is reachable before the timeout, 1 otherwise.
"""

from __future__ import annotations

import argparse
import os
import socket
import sys
import time
import urllib.error
import urllib.request

# name -> ("tcp", host, port) | ("http", url)
SERVICES: dict[str, tuple[str, ...]] = {
    "postgres": ("tcp", "localhost", os.environ.get("POSTGRES_HOST_PORT", "5432")),
    "redis": ("tcp", "localhost", os.environ.get("REDIS_HOST_PORT", "6379")),
    "qdrant": ("http", "http://localhost:6333/readyz"),
    "redpanda": ("tcp", "localhost", "19092"),
    "gateway": ("http", f"http://localhost:{os.environ.get('GATEWAY_HOST_PORT', '8000')}/readyz"),
    "mock-a": ("http", f"http://localhost:{os.environ.get('MOCK_A_HOST_PORT', '9001')}/healthz"),
    "mock-b": ("http", f"http://localhost:{os.environ.get('MOCK_B_HOST_PORT', '9002')}/healthz"),
    "mock-c": ("http", f"http://localhost:{os.environ.get('MOCK_C_HOST_PORT', '9003')}/healthz"),
}


def _check(spec: tuple[str, ...]) -> bool:
    try:
        if spec[0] == "tcp":
            with socket.create_connection((spec[1], int(spec[2])), timeout=2):
                return True
        with urllib.request.urlopen(spec[1], timeout=2) as resp:  # noqa: S310
            return bool(200 <= resp.status < 300)
    except (OSError, urllib.error.URLError):
        return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--services",
        default="postgres,redis,qdrant,redpanda",
        help=f"comma-separated list of: {', '.join(SERVICES)}",
    )
    parser.add_argument("--timeout", type=float, default=60.0, help="seconds to wait overall")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between polls")
    args = parser.parse_args(argv)

    names = [s.strip() for s in args.services.split(",") if s.strip()]
    unknown = [n for n in names if n not in SERVICES]
    if unknown:
        print(f"unknown service(s): {', '.join(unknown)}", file=sys.stderr)
        return 1

    deadline = time.monotonic() + args.timeout
    pending = list(names)
    while pending:
        for n in [p for p in pending if _check(SERVICES[p])]:
            print(f"ready: {n}")
            pending.remove(n)
        if not pending:
            break
        if time.monotonic() >= deadline:
            print(f"timeout waiting for: {', '.join(pending)}", file=sys.stderr)
            return 1
        time.sleep(args.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
