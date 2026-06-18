"""Runnable quickstart for game-net-core.

Define a couple of message types, route incoming frames to ``handle_<msg_type>``
methods, then shut the scheduler down cleanly.

    python example.py
"""

import asyncio
from typing import ClassVar

from game_net_core import Message, MessageMapHandlerBase, Scheduler


class MoveMessage(Message):
    msg_type: ClassVar[str] = 'move'
    x: float = 0.0
    y: float = 0.0


class SayMessage(Message):
    msg_type: ClassVar[str] = 'say'
    text: str = ''
    sender: str = ''


class GameHandler(MessageMapHandlerBase):
    async def handle_move(self, msg: MoveMessage, **kwargs: object) -> None:
        print(f'move -> ({msg.x}, {msg.y})')

    async def handle_say(self, msg: SayMessage, **kwargs: object) -> None:
        print(f'say  -> {msg.sender}: {msg.text}')


async def main() -> None:
    handler = GameHandler()
    incoming = [
        b'{"msg_type": "move", "x": 10.5, "y": 20.3}',
        b'{"msg_type": "say", "text": "hello", "sender": "alice"}',
    ]
    for frame in incoming:
        task = await handler.handle(frame)
        if task is not None:
            await task

    await Scheduler.stop()


if __name__ == '__main__':
    asyncio.run(main())
