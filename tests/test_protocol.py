import json
from collections import defaultdict
from decimal import Decimal
from typing import ClassVar

import pytest

from game_net_core import (
    InfiniteDecimalField,
    Message,
    MessageMapHandlerBase,
    get_all_message_types,
    proto_report,
)


class Chat(Message):
    msg_type: ClassVar[str] = 'test_chat'
    contents: str = ''


class GameOver(Message):
    msg_type: ClassVar[str] = 'test_game_over'
    reason: str = ''


def test_message_to_dict():
    data = GameOver(reason='no_more_seasons').dict()
    assert data['msg_type'] == GameOver.msg_type
    assert isinstance(data['server_time'], int)
    assert data['server_time'] >= 0


def test_server_time_is_stamped_on_construction():
    assert Chat().server_time > 0


def test_explicit_server_time_is_preserved():
    assert Chat(server_time=42).server_time == 42


def test_message_from_json_returns_concrete_subclass():
    payload = {'msg_type': GameOver.msg_type, 'reason': 'no_more_seasons', 'server_time': 1}
    msg = Message.from_json(json.dumps(payload))
    assert isinstance(msg, GameOver)
    assert msg.server_time == 1
    assert msg.msg_type == GameOver.msg_type


def test_json_roundtrip_through_bytes():
    original = Chat(contents='gg', server_time=7)
    assert isinstance(original.json(), bytes)
    assert Message.from_json(original.json()) == original


def test_unknown_message_type_raises_keyerror():
    with pytest.raises(KeyError):
        Message.from_json(json.dumps({'msg_type': 'unknown_type', 'server_time': 1}))


def test_invalid_json_raises_valueerror():
    with pytest.raises(ValueError):
        Message.from_json(b'not json at all')


def test_msg_type_uniqueness():
    type_table = defaultdict(list)
    for msg_type, sub in get_all_message_types():
        type_table[msg_type].append(sub)
    duplicates = [
        f'Type "{msg_type}": {[k.__qualname__ for k in subs]}'
        for msg_type, subs in type_table.items()
        if len(subs) != 1
    ]
    if duplicates:
        pytest.fail(f'Duplicate message types: {duplicates}', pytrace=False)


def test_equality_ignores_server_time():
    a = Chat(contents='hello')
    b = Chat(contents='hello')
    a.server_time = 100
    b.server_time = 200
    assert a.server_time != b.server_time
    assert a == b


def test_conflicting_msg_type_raises():
    with pytest.raises(TypeError):

        class _Dup(Message):
            msg_type: ClassVar[str] = 'test_chat'


def test_missing_msg_type_raises():
    with pytest.raises(TypeError):

        class _NoType(Message):
            pass


def test_registry_includes_deeply_nested_subclasses():
    class _DepthBase(Message):
        msg_type: ClassVar[str] = 'depth_base'

    class _DepthDerived(_DepthBase):
        msg_type: ClassVar[str] = 'depth_derived'

    registered = dict(get_all_message_types())
    assert registered['depth_base'] is _DepthBase
    assert registered['depth_derived'] is _DepthDerived


def test_proto_report_lists_known_types():
    report = proto_report()
    assert report.startswith('Known message types:')
    assert 'test_chat' in report


def test_infinite_decimal_field_roundtrips_through_json():
    class _Priced(Message):
        msg_type: ClassVar[str] = 'priced_x'
        amount: InfiniteDecimalField = Decimal(0)

    infinite = _Priced(amount='inf')
    assert infinite.amount.is_infinite()
    assert b'"inf"' in infinite.json()
    assert Message.from_json(infinite.json()).amount.is_infinite()

    finite = _Priced(amount=42)
    assert Message.from_json(finite.json()).amount == Decimal(42)


def test_infinite_decimal_field_rejects_garbage():
    with pytest.raises(ValueError):
        InfiniteDecimalField.validate(object())


@pytest.mark.asyncio
async def test_async_handler_is_dispatched():
    class Handler(MessageMapHandlerBase):
        def __init__(self):
            super().__init__()
            self.seen = None

        async def handle_test_chat(self, msg, **kwargs):
            self.seen = msg.contents

    handler = Handler()
    task = await handler.handle(Chat(contents='hi').json())
    await task
    assert handler.seen == 'hi'


@pytest.mark.asyncio
async def test_sync_handler_runs_inline_and_returns_none():
    class Handler(MessageMapHandlerBase):
        def __init__(self):
            super().__init__()
            self.seen = None

        def handle_test_chat(self, msg, **kwargs):
            self.seen = msg.contents

    handler = Handler()
    task = await handler.handle(Chat(contents='inline').json())
    assert task is None
    assert handler.seen == 'inline'


@pytest.mark.asyncio
async def test_unknown_message_falls_through_to_hook():
    class _Unhandled(Message):
        msg_type: ClassVar[str] = 'unhandled_x'

    class Handler(MessageMapHandlerBase):
        def __init__(self):
            super().__init__()
            self.unknown = False

        async def on_unknown_message(self, msg, **kwargs):
            self.unknown = True

    handler = Handler()
    task = await handler.handle(_Unhandled().json())
    await task
    assert handler.unknown


@pytest.mark.asyncio
async def test_handler_dispatches_deeply_nested_message_type():
    class _EventBase(Message):
        msg_type: ClassVar[str] = 'evt_base'

    class _SpecificEvent(_EventBase):
        msg_type: ClassVar[str] = 'evt_specific'
        value: int = 0

    class Handler(MessageMapHandlerBase):
        def __init__(self):
            super().__init__()
            self.value = None

        async def handle_evt_specific(self, msg, **kwargs):
            self.value = msg.value

    handler = Handler()
    task = await handler.handle(_SpecificEvent(value=99).json())
    await task
    assert handler.value == 99


@pytest.mark.asyncio
async def test_nested_message_servertime():
    class _Inner(Message):
        msg_type: ClassVar[str] = 'inner_x'
        value: str = ''
        stored_ts: int = 0

    class _Outer(Message):
        msg_type: ClassVar[str] = 'outer_x'
        inner: _Inner = _Inner()

    inner = _Inner(value='nested', server_time=100)
    inner.stored_ts = inner.server_time
    outer = _Outer(inner=inner, server_time=200)
    serialized = outer.dict()

    assert serialized['server_time'] != serialized['inner']['server_time']
    assert serialized['inner']['server_time'] == serialized['inner']['stored_ts']
