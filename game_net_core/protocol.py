"""
Message protocol — polymorphic, self-dispatching messages for
WebSocket / real-time apps on Pydantic + orjson.
"""

import asyncio
import inspect
import logging
from datetime import datetime
from decimal import Decimal
from typing import Any, ClassVar, Dict, Optional, Union
from uuid import UUID

import orjson
from pydantic import BaseModel

from .scheduler import AsyncExceptionCallback

logger = logging.getLogger('game_net_core.protocol')

EntityId = UUID


def ts_now() -> int:
    """Epoch seconds."""
    return int(datetime.now().timestamp())


class InfiniteDecimalField(Decimal):
    """Decimal that also accepts 'inf'."""

    @classmethod
    def __get_validators__(cls):
        yield cls.validate

    @classmethod
    def validate(cls, v, field):
        if isinstance(v, (int, float)) or v == 'inf':
            return cls(v)
        if isinstance(v, Decimal):
            return v
        raise ValueError


def inf_int_encode(v):
    """JSON-encoder: infinite Decimals -> 'inf'."""
    try:
        return int(v)
    except OverflowError:
        if v.is_infinite():
            return 'inf'
        raise


class CustomModel(BaseModel):
    """Pydantic model with orjson serialisation + infinite-decimal support."""

    def json(self, *args, **kwargs) -> bytes:
        return orjson.dumps(
            self.dict(),
            default=self.__json_encoder__,
            option=orjson.OPT_NON_STR_KEYS,
        )

    class Config:
        json_encoders = {Decimal: inf_int_encode}
        json_loads = orjson.loads
        json_dumps = orjson.dumps


class Message(CustomModel):
    """Base protocol message.

    Subclasses must set a non-empty ``msg_type`` class-var.
    Auto-registers in a global type-map so ``from_json()`` dispatches
    to the right class.
    """

    msg_type: ClassVar[str] = ''
    server_time: int = 0
    message_owner: Optional[EntityId] = None

    _type_map: ClassVar[Dict[str, Any]] = {}

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        if not cls.msg_type:
            raise TypeError(
                f'msg_type for class {cls.__qualname__} should be specified'
            )
        existing = Message._type_map.get(cls.msg_type)
        if existing is not None:
            raise TypeError(
                f'Conflicting message type: {cls.msg_type} in classes: '
                f'[{cls.__qualname__}, {existing.__qualname__}]'
            )
        Message._type_map[cls.msg_type] = cls

    @staticmethod
    def from_dict(msg_dict):
        try:
            msg_type = msg_dict['msg_type']
            msg_class = Message._type_map[msg_type]
        except KeyError as e:
            raise KeyError('Unknown message type') from e
        return msg_class.parse_obj(msg_dict)

    @classmethod
    def from_json(cls, raw_msg):
        try:
            msg = orjson.loads(raw_msg)
        except (KeyError, orjson.JSONDecodeError) as e:
            raise ValueError('Message decoding error') from e
        return cls.from_dict(msg)

    def dict(self, *args, **kwargs):
        data = super().dict(*args, **kwargs)
        if 'server_time' in (kwargs.get('exclude') or set()):
            data.pop('server_time', None)
        data['msg_type'] = self.msg_type
        return data

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, Message):
            return (
                self.dict(exclude={'server_time'})
                == other.dict(exclude={'server_time'})
            )
        return False


def get_all_message_types():
    """Yield (msg_type, class) for every registered Message subclass."""
    for sub in Message.__subclasses__():
        yield sub.msg_type, sub


class MessageMapHandlerBase(AsyncExceptionCallback):
    """Dispatches messages to ``handle_<msg_type>`` methods.

    Usage::

        class MyHandler(MessageMapHandlerBase):
            async def handle_chat(self, msg, **kwargs):
                print(f'Chat: {msg.contents}')

        handler = MyHandler()
        await handler.handle(raw_bytes)
    """

    async def on_unknown_message(self, msg: Message, **kwargs):
        logger.debug(f'Unhandled message type: {msg.msg_type}')

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._message_map = {}
        for msg_type, _ in get_all_message_types():
            handler_func = getattr(
                self.__class__, f'handle_{msg_type}', None
            )
            if handler_func is None:
                continue
            self._message_map[msg_type] = handler_func

    async def handle(
        self, raw_message: Union[bytes, str, Message], *args, **kwargs
    ) -> Optional[asyncio.Task]:
        if isinstance(raw_message, (bytes, str)):
            msg = Message.from_json(raw_message)
        else:
            msg = raw_message

        handler_func = self._message_map.get(msg.msg_type)
        if handler_func is None:
            return self.create_task(
                self.on_unknown_message(msg, **kwargs)
            )

        if inspect.iscoroutinefunction(handler_func):
            return self.create_task(
                handler_func(self, msg, *args, **kwargs)
            )
        else:
            handler_func(self, msg, *args, **kwargs)
            return None


class ChatMessage(Message):
    """In-game chat message."""
    msg_type: ClassVar[str] = 'chat'
    contents: str = ''
    sender: Optional[EntityId] = None


class GameOverMessage(Message):
    """Sent when a game session ends."""
    msg_type: ClassVar[str] = 'game_over'
    reason: str = ''
    winner_id: Optional[EntityId] = None


class TurnTimerMessage(Message):
    """Turn timer state notification."""
    msg_type: ClassVar[str] = 'turn_timer'
    remaining_seconds: int = 0
    paused: bool = False


class PlayerJoinedMessage(Message):
    """Broadcast when a player connects."""
    msg_type: ClassVar[str] = 'player_joined'
    player_id: EntityId = None
    display_name: str = ''


class PlayerLeftMessage(Message):
    """Broadcast when a player disconnects."""
    msg_type: ClassVar[str] = 'player_left'
    player_id: EntityId = None


def proto_report():
    """Human-readable list of registered message types."""
    report = ['Known message types:']
    for msg_type, klass in get_all_message_types():
        report.append(f'  {msg_type:30s} <- {klass.__qualname__}')
    return '\n'.join(report)
