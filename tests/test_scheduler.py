import asyncio

import pytest

from game_net_core import AsyncExceptionCallback, Scheduler
from game_net_core.scheduler import create_task


@pytest.mark.asyncio
async def test_instance_is_per_loop_singleton():
    a = Scheduler.instance()
    b = Scheduler.instance()
    assert a is b
    assert a.loop is asyncio.get_running_loop()


@pytest.mark.asyncio
async def test_create_task_is_tracked_then_discarded():
    sched = Scheduler.instance()
    done = asyncio.Event()

    async def work():
        done.set()

    task = sched.create_task(work())
    assert len(sched) == 1
    await task
    await asyncio.sleep(0)
    assert done.is_set()
    assert len(sched) == 0


@pytest.mark.asyncio
async def test_shutdown_cancels_inflight_tasks_and_is_idempotent():
    sched = Scheduler.instance()
    started = asyncio.Event()

    async def long_running():
        started.set()
        await asyncio.sleep(100)

    task = sched.create_task(long_running())
    await started.wait()
    assert len(sched) == 1

    await sched.shutdown()
    assert sched.closed
    assert task.cancelled()

    await sched.shutdown()


@pytest.mark.asyncio
async def test_adopt_after_shutdown_cancels_the_task():
    sched = Scheduler.instance()
    await sched.shutdown()

    async def orphan():
        await asyncio.sleep(100)

    task = asyncio.get_running_loop().create_task(orphan())
    sched.adopt_running_task(task)
    await asyncio.gather(task, return_exceptions=True)
    assert task.cancelled()


@pytest.mark.asyncio
async def test_stop_removes_scheduler_for_loop():
    sched = Scheduler.instance()
    await Scheduler.stop()
    assert Scheduler.instance() is not sched


@pytest.mark.asyncio
async def test_exception_routed_to_handler_with_creation_stack():
    captured = {}

    class Worker(AsyncExceptionCallback):
        def task_done_handler(self, task, exc, *, creation_stack=None):
            captured['exc'] = exc
            captured['stack'] = creation_stack

    worker = Worker()

    async def boom():
        raise ValueError('kaboom')

    task = worker.create_task(boom())
    await asyncio.gather(task, return_exceptions=True)
    await asyncio.sleep(0)

    assert isinstance(captured['exc'], ValueError)
    assert captured['stack'] is not None
    assert id(task) not in worker._creation_stacks


@pytest.mark.asyncio
async def test_cancelled_task_does_not_trigger_handler():
    calls = []

    class Worker(AsyncExceptionCallback):
        def task_done_handler(self, task, exc, *, creation_stack=None):
            calls.append(exc)

    worker = Worker()

    async def long_running():
        await asyncio.sleep(100)

    task = worker.create_task(long_running())
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await asyncio.sleep(0)
    assert calls == []


@pytest.mark.asyncio
async def test_shutdown_timeout_logs_unfinished_tasks(caplog):
    sched = Scheduler.instance()

    async def slow_to_cancel():
        try:
            await asyncio.sleep(100)
        finally:
            await asyncio.sleep(0.3)

    task = sched.create_task(slow_to_cancel())
    await asyncio.sleep(0)
    with caplog.at_level('WARNING', logger='game_net_core.scheduler'):
        await sched.shutdown(timeout=0.05)
    assert any('timed out' in record.getMessage() for record in caplog.records)
    await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_standalone_create_task_runs_and_is_tracked():
    sched = Scheduler.instance()
    ran = asyncio.Event()

    async def work():
        ran.set()

    task = create_task(work())
    assert len(sched) == 1
    await task
    assert ran.is_set()
