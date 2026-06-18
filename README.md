# game-net-core

[![CI](https://github.com/karapyz/game-net-core/actions/workflows/ci.yml/badge.svg)](https://github.com/karapyz/game-net-core/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.9%20%E2%80%93%203.12-blue)](https://www.python.org/)
[![Checked with mypy](https://img.shields.io/badge/mypy-strict-blue)](https://mypy-lang.org/)
[![Ruff](https://img.shields.io/badge/lint-ruff-261230)](https://github.com/astral-sh/ruff)

Two small, dependency-light `asyncio` building blocks for real-time / multiplayer
backends, extracted and generalised from a production simulation that served
~1000 concurrent WebSocket clients:

- **`protocol`** — a polymorphic, self-dispatching message framework. Subclasses
  register themselves by `msg_type`, raw frames decode straight to the right class,
  and messages route to `handle_<msg_type>` methods.
- **`scheduler`** — per-event-loop fire-and-forget task management with graceful
  shutdown and exception reporting, side-stepping the two classic `asyncio`
  footguns (tasks garbage-collected mid-flight; exceptions swallowed silently).

Built on [Pydantic v2](https://docs.pydantic.dev/) + [orjson](https://github.com/ijl/orjson).
Fully typed (ships `py.typed`), `mypy --strict` clean, tested on Python 3.9–3.12.

## Install

```bash
pip install -e ".[dev]"   # editable install with the dev toolchain
```

## Quickstart

```python
import asyncio
from typing import ClassVar

from game_net_core import Message, MessageMapHandlerBase, Scheduler


class MoveMessage(Message):
    msg_type: ClassVar[str] = 'move'
    x: float = 0.0
    y: float = 0.0


class GameHandler(MessageMapHandlerBase):
    async def handle_move(self, msg: MoveMessage, **kwargs: object) -> None:
        print(f'move -> ({msg.x}, {msg.y})')


async def main() -> None:
    handler = GameHandler()
    task = await handler.handle(b'{"msg_type": "move", "x": 10.5, "y": 20.3}')
    if task is not None:
        await task
    await Scheduler.stop()  # cancels anything still in flight


asyncio.run(main())
```

A complete, runnable version lives in [`example.py`](example.py):

```bash
python example.py
```

## How it works

### Protocol — register, decode, dispatch

Every concrete `Message` subclass declares a unique `msg_type` and is registered
automatically via `__init_subclass__` — a duplicate or missing `msg_type` raises at
import time, so collisions can never reach production silently.

```python
msg.json()                  # bytes, via orjson
Message.from_json(raw)      # the concrete subclass instance
```

Handlers subclass `MessageMapHandlerBase` and implement `handle_<msg_type>`.
Resolution is by message type at any inheritance depth, async **or** sync:

- `async def handle_x(...)` is scheduled as a tracked task (returned from `handle`);
- `def handle_x(...)` runs inline;
- unknown types fall through to `on_unknown_message`.

`server_time` is stamped (epoch seconds, UTC) at construction unless provided, and
equality deliberately ignores it, so two logically equal messages compare equal
regardless of when each was stamped. Decimal fields serialise through orjson, with
`InfiniteDecimalField` supporting infinite values (`'inf'`).

### Scheduler — own your fire-and-forget tasks

```python
from game_net_core import Scheduler, AsyncExceptionCallback


class Worker(AsyncExceptionCallback):
    def task_done_handler(self, task, exc, *, creation_stack=None):
        report_to_sentry(exc, creation_stack)


worker = Worker()
worker.create_task(do_background_work())
...
await Scheduler.stop(timeout=5)
```

The scheduler keeps a strong reference to every task it owns until it finishes or
the scheduler is shut down. Exceptions from fire-and-forget tasks are routed to
`task_done_handler` together with the **creation** stack — otherwise a fire-and-forget
traceback points only at event-loop internals, not at the call site that spawned it.

## Development

```bash
pip install -e ".[dev]"

ruff check .            # lint
ruff format --check .   # formatting
mypy                    # strict type-checking
pytest --cov            # tests + coverage
```

CI runs the full gate (lint + types + tests) across Python 3.9–3.12 on every push
and pull request.
