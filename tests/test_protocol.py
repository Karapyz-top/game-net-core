import asyncio
import json
from collections import defaultdict
from typing import Any, ClassVar, Dict, List

import pytest

from game_net_core import Message, MessageMapHandlerBase, get_all_message_types
from game_net_core.protocol import (
    ChatMessage,
    GameOverMessage,
    TurnTimerMessage,
    ts_now,
)


def test_message_to_dict():
    msg = GameOverMessage(reason='no_more_seasons')
    js = msg.dict()
    assert js['msg_type'] == GameOverMessage.msg_type
    assert isinstance(js['server_time'], int)
    assert js['server_time'] >= 0


def test_message_from_json():
    js = {
        'msg_type': GameOverMessage.msg_type,
        'reason': 'no_more_seasons',
        'server_time': 1,
    }
    msg = Message.from_json(json.dumps(js))
    assert msg.server_time == 1
    assert isinstance(msg, GameOverMessage)
    assert msg.msg_type == GameOverMessage.msg_type


def test_message_type_unknown():
    with pytest.raises(KeyError):
        Message.from_json(
            json.dumps({'msg_type': 'unknown_type', 'server_time': 1})
        )


def test_message_invalid():
    with pytest.raises(ValueError):
        Message.from_json(b'not json at all')


def test_msg_type_uniqueness():
    type_table = defaultdict(list)
    for msg_type, sub in get_all_message_types():
        if msg_type:
            type_table[msg_type].append(sub)

    duplicates = []
    for msg_type, subs in type_table.items():
        if len(subs) != 1:
            duplicates.append(f'Type "{msg_type}": {[k.__qualname__ for k in subs]}')

    if duplicates:
        pytest.fail(f'Duplicate message types: {duplicates}', pytrace=False)


def test_message_equality():
    msg_a = ChatMessage(contents='hello')
    msg_b = ChatMessage(contents='hello')
    assert msg_a == msg_b

    msg_a.server_time = 100
    msg_b.server_time = 200
    assert msg_a.server_time != msg_b.server_time
    assert msg_a == msg_b


class TestHandler(MessageMapHandlerBase):
    __test__ = False
    def __init__(self):
        super().__init__()
        self.unknown_triggered = False
        self.chat_triggered = False

    async def on_unknown_message(self, msg: Message, **kwargs):
        self.unknown_triggered = True

    async def handle_chat(self, msg: Message, *args, **kwargs):
        self.chat_triggered = True


@pytest.mark.asyncio
async def test_known_message_dispatched():
    handler = TestHandler()
    task = await handler.handle(ChatMessage().json())
    await task
    assert handler.chat_triggered
    assert not handler.unknown_triggered


@pytest.mark.asyncio
async def test_unknown_message_dispatched():
    class Unhandled(Message):
        msg_type: ClassVar[str] = 'unhandled'

    handler = TestHandler()
    task = await handler.handle(Unhandled().json())
    await task
    assert not handler.chat_triggered
    assert handler.unknown_triggered


def test_conflicting_msg_type_raises():
    with pytest.raises(TypeError):

        class _(Message):
            msg_type: ClassVar[str] = 'chat'


def test_missing_msg_type_raises():
    with pytest.raises(TypeError):

        class _(Message):
            pass


@pytest.mark.asyncio
async def test_nested_message_servertime():
    class Inner(Message):
        msg_type: ClassVar[str] = 'inner'
        value: str = ''
        stored_ts: int = 0

    class Outer(Message):
        msg_type: ClassVar[str] = 'outer'
        inner: Inner = None

    inner = Inner(value='nested', server_time=100)
    inner.stored_ts = inner.server_time

    outer = Outer(inner=inner, server_time=200)
    serialized = outer.dict()

    assert serialized['server_time'] != serialized['inner']['server_time']
    assert serialized['inner']['server_time'] == serialized['inner']['stored_ts']
