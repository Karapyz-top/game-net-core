# game-net-core

Async networking primitives for multiplayer games. Extracted from a real-time business simulation handling ~1000 concurrent WebSocket clients.

## Modules

- **scheduler.py** — Per-event-loop fire-and-forget task manager. Tracks async tasks, provides graceful shutdown, reports exceptions via pluggable callbacks.
- **protocol.py** — Polymorphic message framework. Auto-registers subclasses via `msg_type` (`__init_subclass__`), dispatches `from_json()` to the right class, dispatches to `handle_<msg_type>` handlers. Built on Pydantic + orjson.

## Tests

```bash
pip install -e ".[dev]"
pytest tests/
```
