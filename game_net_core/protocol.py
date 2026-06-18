"""Polymorphic, self-dispatching message protocol for real-time / WebSocket apps."""

from __future__ import annotations

import asyncio
import inspect
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable, ClassVar, Dict, Iterator, Optional, Tuple, Type, Union
from uuid import UUID

import orjson
from pydantic import BaseModel, Field
from pydantic_core import core_schema

from .scheduler import AsyncExceptionCallback

logger = logging.getLogger('game_net_core.protocol')

EntityId = UUID
RawMessage = Union[bytes, str]


def ts_now() -> int:
    """Current server time as epoch seconds (UTC)."""
    return int(datetime.now(timezone.utc).timestamp())


class InfiniteDecimalField(Decimal):
    """``Decimal`` that also accepts the string ``'inf'``."""

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> core_schema.CoreSchema:
        return core_schema.no_info_plain_validator_function(cls.validate)

    @classmethod
    def validate(cls, v: Any) -> 'InfiniteDecimalField':
        if isinstance(v, Decimal):
            return cls(v)
        if isinstance(v, (int, float)) or v == 'inf':
            return cls(v)
        raise ValueError(f'Cannot interpret {v!r} as a Decimal')


def inf_int_encode(v: Decimal) -> Union[int, str]:
    """Encode a ``Decimal``; infinite values become the string ``'inf'``."""
    try:
        return int(v)
    except OverflowError:
        if v.is_infinite():
            return 'inf'
        raise


def _orjson_default(v: Any) -> Any:
    if isinstance(v, Decimal):
        return inf_int_encode(v)
    raise TypeError(f'Object of type {type(v).__name__} is not JSON serialisable')


class CustomModel(BaseModel):
    """Pydantic model serialised through orjson, with v1-style ``dict``/``json`` shims."""

    def dict(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return self.model_dump(*args, **kwargs)

    def json(self, *args: Any, **kwargs: Any) -> bytes:  # type: ignore[override]
        return orjson.dumps(
            self.dict(*args, **kwargs),
            default=_orjson_default,
            option=orjson.OPT_NON_STR_KEYS,
        )


class Message(CustomModel):
    """Base protocol message; subclasses register by a unique ``msg_type``.

    ``server_time`` is stamped (epoch seconds, UTC) at construction unless provided.
    """

    msg_type: ClassVar[str] = ''
    server_time: int = Field(default_factory=ts_now)
    message_owner: Optional[EntityId] = None

    _type_map: ClassVar[Dict[str, Type['Message']]] = {}

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if not cls.msg_type:
            raise TypeError(f'msg_type for class {cls.__qualname__} should be specified')
        existing = Message._type_map.get(cls.msg_type)
        if existing is not None:
            raise TypeError(
                f'Conflicting message type {cls.msg_type!r} in classes: '
                f'[{cls.__qualname__}, {existing.__qualname__}]'
            )
        Message._type_map[cls.msg_type] = cls

    @staticmethod
    def from_dict(msg_dict: Dict[str, Any]) -> 'Message':
        """Build the concrete message named by ``msg_dict['msg_type']``."""
        try:
            msg_class = Message._type_map[msg_dict['msg_type']]
        except KeyError as exc:
            raise KeyError('Unknown message type') from exc
        return msg_class.model_validate(msg_dict)

    @classmethod
    def from_json(cls, raw_msg: RawMessage) -> 'Message':
        """Decode a raw JSON frame into a concrete message."""
        try:
            payload = orjson.loads(raw_msg)
        except orjson.JSONDecodeError as exc:
            raise ValueError('Message decoding error') from exc
        return cls.from_dict(payload)

    def dict(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        data = super().dict(*args, **kwargs)
        if 'server_time' in (kwargs.get('exclude') or set()):
            data.pop('server_time', None)
        data['msg_type'] = self.msg_type
        return data

    def __eq__(self, other: object) -> bool:
        """Compare by content, ignoring ``server_time``."""
        if isinstance(other, Message):
            return self.dict(exclude={'server_time'}) == other.dict(exclude={'server_time'})
        return NotImplemented

    __hash__ = None  # type: ignore[assignment]


def get_all_message_types() -> Iterator[Tuple[str, Type[Message]]]:
    """Yield ``(msg_type, class)`` for every registered message type."""
    yield from Message._type_map.items()


def proto_report() -> str:
    """Human-readable listing of every registered message type."""
    lines = ['Known message types:']
    for msg_type, klass in sorted(get_all_message_types()):
        lines.append(f'  {msg_type:30s} <- {klass.__qualname__}')
    return '\n'.join(lines)


class MessageMapHandlerBase(AsyncExceptionCallback):
    """Routes decoded messages to ``handle_<msg_type>`` methods (async or sync)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._handler_cache: Dict[str, Optional[Callable[..., Any]]] = {}

    async def on_unknown_message(self, msg: Message, **kwargs: Any) -> None:
        logger.debug('Unhandled message type: %s', msg.msg_type)

    def _resolve_handler(self, msg_type: str) -> Optional[Callable[..., Any]]:
        if msg_type not in self._handler_cache:
            self._handler_cache[msg_type] = getattr(self, f'handle_{msg_type}', None)
        return self._handler_cache[msg_type]

    async def handle(
        self, raw_message: Union[RawMessage, Message], *args: Any, **kwargs: Any
    ) -> Optional[asyncio.Task[Any]]:
        """Decode (if needed) and dispatch; returns the task for async handlers."""
        msg = (
            Message.from_json(raw_message) if isinstance(raw_message, (bytes, str)) else raw_message
        )
        handler = self._resolve_handler(msg.msg_type)
        if handler is None:
            return self.create_task(self.on_unknown_message(msg, **kwargs))
        if inspect.iscoroutinefunction(handler):
            return self.create_task(handler(msg, *args, **kwargs))
        handler(msg, *args, **kwargs)
        return None
