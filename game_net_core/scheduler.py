"""Per-event-loop fire-and-forget task management with exception reporting."""

from __future__ import annotations

import asyncio
import logging
import traceback
from typing import Any, ClassVar, Coroutine, Dict, Optional, Set

logger = logging.getLogger('game_net_core.scheduler')

Coro = Coroutine[Any, Any, Any]


class Scheduler:
    """Tracks fire-and-forget tasks for one event loop and cancels them on shutdown."""

    _loop_schedulers: ClassVar[Dict[asyncio.AbstractEventLoop, 'Scheduler']] = {}

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._tasks: Set[asyncio.Task[Any]] = set()
        self._closed = False

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    @property
    def closed(self) -> bool:
        return self._closed

    def __len__(self) -> int:
        return len(self._tasks)

    def create_task(self, coro: Coro) -> asyncio.Task[Any]:
        """Schedule *coro* and track the resulting task."""
        task = self._loop.create_task(coro)
        self.adopt_running_task(task)
        return task

    def adopt_running_task(self, task: asyncio.Task[Any]) -> None:
        """Take ownership of *task*; after shutdown it is cancelled instead."""
        if self._closed:
            logger.warning('Scheduler for loop %r is closed; cancelling task', self._loop)
            task.cancel()
            return
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def shutdown(self, *, timeout: Optional[float] = None) -> None:
        """Cancel every tracked task and wait for them to unwind (idempotent)."""
        if self._closed:
            return
        self._closed = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if not tasks:
            return
        gathered = asyncio.gather(*tasks, return_exceptions=True)
        if timeout is None:
            await gathered
            return
        try:
            await asyncio.wait_for(gathered, timeout)
        except asyncio.TimeoutError:
            still_running = sum(not task.done() for task in tasks)
            logger.warning('Scheduler shutdown timed out; %d task(s) still running', still_running)

    @classmethod
    def instance(cls, loop: Optional[asyncio.AbstractEventLoop] = None) -> 'Scheduler':
        """Return the scheduler for *loop* (defaulting to the running loop)."""
        if loop is None:
            loop = asyncio.get_running_loop()
        scheduler = cls._loop_schedulers.get(loop)
        if scheduler is None:
            scheduler = cls(loop)
            cls._loop_schedulers[loop] = scheduler
        return scheduler

    @classmethod
    async def stop(
        cls,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        *,
        timeout: Optional[float] = None,
    ) -> None:
        """Shut down and forget the scheduler for *loop*."""
        if loop is None:
            loop = asyncio.get_running_loop()
        scheduler = cls._loop_schedulers.pop(loop, None)
        if scheduler is None:
            logger.warning('stop() called for loop %r with no scheduler', loop)
            return
        await scheduler.shutdown(timeout=timeout)


class AsyncExceptionCallback:
    """Mixin: managed fire-and-forget tasks that report exceptions to a handler.

    Exceptions are routed to :meth:`task_done_handler` with the stack captured where
    the task was created. Override the handler to forward to Sentry, metrics, etc.
    """

    def __init__(self, *args: object, **kwargs: object) -> None:
        super().__init__()
        self._scheduler: Optional[Scheduler] = None
        self._creation_stacks: Dict[int, str] = {}

    def task_done_handler(
        self,
        task: asyncio.Task[Any],
        exc: BaseException,
        *,
        creation_stack: Optional[str] = None,
    ) -> None:
        """Handle an exception raised by a scheduled task. Override to customise."""
        logger.error(
            'Scheduled task raised %r. Created at:\n%s',
            exc,
            creation_stack or '<stack unavailable>',
            exc_info=exc,
        )

    def _done_callback(self, task: asyncio.Task[Any]) -> None:
        creation_stack = self._creation_stacks.pop(id(task), None)
        try:
            exc = task.exception()
        except asyncio.CancelledError:
            return
        if exc is None:
            return
        try:
            self.task_done_handler(task, exc, creation_stack=creation_stack)
        except Exception:
            logger.exception('task_done_handler itself raised')

    def _get_scheduler(self) -> Scheduler:
        if self._scheduler is None:
            try:
                self._scheduler = Scheduler.instance()
            except RuntimeError as exc:
                raise RuntimeError(
                    'AsyncExceptionCallback can only be used from a running event loop'
                ) from exc
        return self._scheduler

    def create_task(self, coro: Coro) -> asyncio.Task[Any]:
        """Schedule *coro* as a tracked fire-and-forget task."""
        task = self._get_scheduler().create_task(coro)
        self._creation_stacks[id(task)] = ''.join(traceback.format_stack()[:-1])
        task.add_done_callback(self._done_callback)
        return task

    def adopt_running_task(self, task: asyncio.Task[Any]) -> None:
        """Take ownership of an externally created *task*."""
        self._get_scheduler().adopt_running_task(task)
        task.add_done_callback(self._done_callback)


def _log_task_exception(task: asyncio.Task[Any]) -> None:
    try:
        exc = task.exception()
    except asyncio.CancelledError:
        return
    if exc is not None:
        logger.error('Scheduled task raised %r', exc, exc_info=exc)


def create_task(coro: Coro, loop: Optional[asyncio.AbstractEventLoop] = None) -> asyncio.Task[Any]:
    """Standalone fire-and-forget helper backed by the per-loop scheduler."""
    task = Scheduler.instance(loop).create_task(coro)
    task.add_done_callback(_log_task_exception)
    return task
