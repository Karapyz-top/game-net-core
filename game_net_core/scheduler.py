"""
Scheduler — per-loop fire-and-forget task manager.
Tracks tasks, provides graceful shutdown, reports exceptions.
"""

import asyncio
import logging
import traceback
from io import StringIO
from typing import Dict

logger = logging.getLogger('game_net_core.scheduler')


class Scheduler:
    """Per-loop task tracker. Ensures tasks are cancelled on shutdown."""

    loop_schedulers: Dict[asyncio.AbstractEventLoop, 'Scheduler'] = {}

    def __init__(self, loop):
        self.tasks = set()
        self.loop = loop

    def __del__(self):
        if self.tasks:
            logger.error(
                f'Scheduler for loop {self.loop} destroyed, '
                f'but had unfinished tasks'
            )

    def adopt_running_task(self, task):
        if self.tasks is None:
            logger.warning('Attempt to add task after shutdown, cancelling...')
            task.cancel()
            return
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def create_task(self, coro) -> asyncio.Task:
        task = self.loop.create_task(coro)
        self.adopt_running_task(task)
        return task

    async def _shutdown(self):
        if self.tasks is None:
            logger.warning('Already stopped')
            return
        tasks = self.tasks
        for task in tasks:
            task.cancel()
        self.tasks = None
        await asyncio.gather(*tasks, return_exceptions=True)

    @classmethod
    def instance(cls, loop=None):
        if loop is None:
            loop = asyncio.get_running_loop()
        try:
            return cls.loop_schedulers[loop]
        except KeyError:
            logger.info(f'Starting new scheduler for loop {loop}...')
            scheduler = Scheduler(loop)
            cls.loop_schedulers[loop] = scheduler
            return scheduler

    @classmethod
    async def stop(cls, loop):
        logger.info(f'Stopping scheduler for loop {loop}...')
        try:
            scheduler = cls.loop_schedulers.pop(loop)
        except KeyError:
            logger.warning(
                f'stop was called for loop {loop}, '
                f'but scheduler does not exist'
            )
            return
        await scheduler._shutdown()


class AsyncExceptionCallback:
    """Mixin that adds managed fire-and-forget task creation.

    Tasks tracked by per-loop Scheduler; exceptions go to
    *task_done_handler* (override to customise).
    """

    def __init__(self, *args, **kwargs):
        super().__init__()
        self.__scheduler = None
        self.__stacks = {}

    def task_done_handler(self, task, ex):
        """Override for custom exception handling (e.g. Sentry)."""
        logger.exception('Task raised exception', exc_info=ex)

    def _done_callback(self, task):
        try:
            ex = task.exception()
        except asyncio.CancelledError:
            logger.debug('Scheduled task has been cancelled')
            return
        if not ex:
            return
        try:
            self.task_done_handler(task, ex)
        except Exception:
            logger.exception('Handler raised an exception')

    def _get_scheduler(self):
        if self.__scheduler is None:
            try:
                self.__scheduler = Scheduler.instance()
            except RuntimeError as ex:
                raise RuntimeError(
                    'This class can only be instantiated '
                    'from a running asyncio loop'
                ) from ex
        return self.__scheduler

    def create_task(self, coro):
        """Schedule *coro* as a fire-and-forget task."""
        task = self._get_scheduler().create_task(coro)
        self.__stacks[id(task)] = traceback.format_stack()
        task.add_done_callback(self._done_callback)
        return task

    def adopt_running_task(self, task):
        """Take ownership of an externally created task."""
        self._get_scheduler().adopt_running_task(task)
        task.add_done_callback(self._done_callback)


def _simple_done_callback(task):
    try:
        ex = task.exception()
    except asyncio.CancelledError:
        logger.debug('Scheduled task has been cancelled')
        return
    if ex:
        logger.exception('Task raised exception', exc_info=ex)


def create_task(coro, loop=None):
    """Standalone fire-and-forget helper."""
    task_creator = Scheduler.instance(loop)
    if loop is None:
        loop = task_creator.loop
    task = task_creator.create_task(coro)
    task.add_done_callback(_simple_done_callback)
    return task, loop
