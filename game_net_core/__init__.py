"""Async networking primitives for multiplayer games.

* :mod:`~game_net_core.protocol` — polymorphic, self-dispatching messages.
* :mod:`~game_net_core.scheduler` — per-event-loop fire-and-forget task management.
"""

from .protocol import (
    CustomModel,
    EntityId,
    InfiniteDecimalField,
    Message,
    MessageMapHandlerBase,
    get_all_message_types,
    proto_report,
    ts_now,
)
from .scheduler import AsyncExceptionCallback, Scheduler, create_task

__all__ = [
    'AsyncExceptionCallback',
    'CustomModel',
    'EntityId',
    'InfiniteDecimalField',
    'Message',
    'MessageMapHandlerBase',
    'Scheduler',
    'create_task',
    'get_all_message_types',
    'proto_report',
    'ts_now',
]
