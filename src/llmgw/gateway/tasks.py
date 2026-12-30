"""Tracked background tasks (finalize/reconcile work that must outlive the request)."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from typing import Any

from llmgw.shared.logging import get_logger

logger = get_logger(__name__)


class BackgroundTasks:
    """Holds strong references to spawned tasks and drains them on shutdown."""

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[Any]] = set()

    def spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._done)
        return task

    def _done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.error("background_task_failed", error=repr(task.exception()))

    @property
    def pending(self) -> int:
        return len(self._tasks)

    async def drain(self, timeout: float) -> None:  # noqa: ASYNC109 - bounded wait, not a deadline
        """Wait up to ``timeout`` seconds for pending tasks, then cancel the stragglers."""
        if not self._tasks:
            return
        _, pending = await asyncio.wait(set(self._tasks), timeout=timeout)
        for task in pending:
            task.cancel()
        if pending:
            logger.warning("background_tasks_cancelled", count=len(pending))
            await asyncio.gather(*pending, return_exceptions=True)
