"""Collector reconnect pacing on normal WebSocket closure."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from decimal import Decimal
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy import Engine
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from baqs.market_data import runner
from baqs.market_data.repository import MarketStreamStore
from baqs.market_data.schema import FinalCandle, PublicAccessRestricted
from baqs.settings import Settings


def test_closed_silent_and_invalid_websockets_back_off_and_reset_on_a_candle(
    db_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    connections = iter(([], [], ["{}"], ['{"future": true}'], ["stall"]))
    delays: list[float] = []
    status_store = MarketStreamStore(db_engine)
    candle = FinalCandle(
        "BTCUSDT",
        "1m",
        0,
        60_000,
        Decimal(100),
        Decimal(101),
        Decimal(99),
        Decimal(100),
        Decimal(1),
        Decimal(100),
        1,
        "WS",
    )
    future_candle = replace(candle, open_ms=60_000, close_ms=120_000)

    async def frames(messages: list[str]) -> AsyncIterator[str]:
        for message in messages:
            if message == "stall":
                await asyncio.Future()
            yield message

    @asynccontextmanager
    async def connect(*args: object, **kwargs: object) -> AsyncIterator[AsyncIterator[str]]:
        messages = next(connections, None)
        if messages is None:
            raise asyncio.CancelledError
        yield frames(messages)

    async def sleep(delay: float) -> None:
        assert status_store.health()["status"] == "DISCONNECTED"
        delays.append(delay)

    service = Mock(bootstrap_all=AsyncMock(), ingest=AsyncMock(return_value="CREATED"))
    settings = Settings(_env_file=None, database_url="sqlite:///:memory:")
    monkeypatch.setattr(runner, "get_settings", lambda: settings)
    monkeypatch.setattr(runner, "configure_logging", lambda _level: None)
    monkeypatch.setattr(runner, "make_engine", lambda _settings: db_engine)
    monkeypatch.setattr(runner, "worker_connection", lambda *_args: db_engine.connect())
    monkeypatch.setattr(runner, "PublicMarketDataService", Mock(return_value=service))
    monkeypatch.setattr(runner, "connect", connect)
    monkeypatch.setattr(runner, "STREAM_IDLE_TIMEOUT_SECONDS", 0.02)
    monkeypatch.setattr(runner, "time_ns", lambda: candle.close_ms * 1_000_000)
    monkeypatch.setattr(runner, "from_ws_message", Mock(side_effect=[candle, future_candle]))
    monkeypatch.setattr(runner.asyncio, "sleep", sleep)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(runner.run_collector())

    assert delays == [1.0, 2.0, 1.0, 2.0, 4.0]
    assert service.bootstrap_all.await_count == 5
    service.ingest.assert_awaited_once_with(candle)


@pytest.mark.parametrize("refusal", ["rest", "websocket"])
def test_451_stops_collector_without_reconnect(
    db_engine: Engine, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    requests = 0
    connections = 0

    def restricted(_: runner.httpx.Request) -> runner.httpx.Response:
        nonlocal requests
        requests += 1
        return runner.httpx.Response(451)

    @asynccontextmanager
    async def connect(*_args: object, **_kwargs: object) -> AsyncIterator[None]:
        nonlocal connections
        connections += 1
        if refusal == "websocket":
            raise InvalidStatus(Response(451, "Unavailable for Legal Reasons", Headers()))
        yield None  # REST bootstrap must stop before consuming websocket messages.

    client = runner.httpx.AsyncClient
    settings = Settings(_env_file=None, database_url="sqlite:///:memory:")
    monkeypatch.setattr(runner, "get_settings", lambda: settings)
    monkeypatch.setattr(runner, "configure_logging", lambda _level: None)
    monkeypatch.setattr(runner, "make_engine", lambda _settings: db_engine)
    monkeypatch.setattr(runner, "worker_connection", lambda *_args: db_engine.connect())
    monkeypatch.setattr(runner, "connect", connect)
    monkeypatch.setattr(
        runner.httpx,
        "AsyncClient",
        lambda **kwargs: client(
            **kwargs, transport=runner.httpx.MockTransport(restricted), trust_env=False
        ),
    )
    monkeypatch.setattr(
        runner.asyncio, "sleep", AsyncMock(side_effect=AssertionError("Unexpected reconnect"))
    )
    with monkeypatch.context() as patch:
        patch.setattr(db_engine, "dispose", Mock())
        with pytest.raises(PublicAccessRestricted, match="HTTP 451"):
            asyncio.run(runner.run_collector())
        assert MarketStreamStore(db_engine).health()["status"] == "DISCONNECTED"
    assert connections == 1
    assert requests == (1 if refusal == "rest" else 0)
