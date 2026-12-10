"""Accelerated PAPER lifecycle with real PostgreSQL and a local exchange fixture."""

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, func, insert, make_url, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session
from websockets.asyncio.server import ServerConnection, serve

from baqs import api
from baqs.db import WorkerLockLost, make_engine
from baqs.market_data import repository
from baqs.market_data import runner as collector
from baqs.market_data.repository import CandleStore, MarketStreamStore
from baqs.market_data.schema import INTERVAL_MS, SYMBOLS, from_rest_row
from baqs.models import Candle, RegimeSnapshot
from baqs.operations import paper_soak
from baqs.operations.coverage import audit_coverage
from baqs.regime import runner as classifier
from baqs.regime.gate import GateState
from baqs.regime.rules import RegimeUnavailable
from baqs.settings import Settings

MINUTE = INTERVAL_MS["1m"]
FIVE_MIN = INTERVAL_MS["5m"]
HOUR = INTERVAL_MS["1h"]
ANCHOR = int(datetime(2025, 1, 1, tzinfo=UTC).timestamp() * 1000)
HISTORY_BARS = {"1m": 120, "5m": 120, "15m": 2920, "1h": 120}


def _moment(stamp: int) -> datetime:
    return datetime.fromtimestamp(stamp / 1000, UTC)


def _rest_row(open_ms: int, step: int) -> list[object]:
    return [open_ms, "100", "101", "99", "100", "1", open_ms + step - 1, "100", 1]


def _frame(symbol: str, timeframe: str, open_ms: int, *, closed: bool = True) -> str:
    return json.dumps(
        {
            "stream": f"{symbol.lower()}@kline_{timeframe}",
            "data": {
                "e": "kline",
                "s": symbol,
                "k": {
                    "s": symbol,
                    "i": timeframe,
                    "x": closed,
                    "t": open_ms,
                    "T": open_ms + INTERVAL_MS[timeframe] - 1,
                    "o": "100",
                    "h": "101",
                    "l": "99",
                    "c": "100",
                    "v": "1",
                    "q": "100",
                    "n": 1,
                },
            },
        }
    )


@pytest.fixture
def paper_database() -> Iterator[tuple[Engine, Settings]]:
    url = os.environ.get("BAQS_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("PostgreSQL integration URL not provided")
    admin = create_engine(url)
    schema = f"paper_recovery_{uuid4().hex}"
    with admin.begin() as connection:
        connection.execute(text(f"CREATE SCHEMA {schema}"))
    test_url = make_url(url).update_query_dict({"options": f"-c search_path={schema}"})
    settings = Settings(
        _env_file=None,
        database_url=test_url.render_as_string(hide_password=False),
        environment="PAPER",
        live_enabled=False,
    )
    engine = make_engine(settings)
    try:
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            env=dict(
                os.environ,
                BAQS_DATABASE_URL=settings.database_url,
                BAQS_ENVIRONMENT="PAPER",
                BAQS_LIVE_ENABLED="false",
            ),
            check=True,
            timeout=30,
        )
        yield engine, settings
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f"DROP SCHEMA {schema} CASCADE"))
        admin.dispose()


def _seed_warmup(engine: Engine) -> None:
    rows = []
    for symbol in SYMBOLS:
        for timeframe in ("15m", "1h"):
            step = INTERVAL_MS[timeframe]
            for open_ms in range(ANCHOR - HISTORY_BARS[timeframe] * step, ANCHOR, step):
                rows.append(
                    {
                        "symbol": symbol,
                        "timeframe": timeframe,
                        "open_time": _moment(open_ms),
                        "close_time": _moment(open_ms + step),
                        "open": Decimal(100),
                        "high": Decimal(101),
                        "low": Decimal(99),
                        "close": Decimal(100),
                        "volume": Decimal(1),
                        "quote_volume": Decimal(100),
                        "trade_count": 1,
                        "source": "REST",
                        "is_final": True,
                    }
                )
    with engine.begin() as connection:
        connection.execute(insert(Candle), rows)


def test_paper_day_recovers_all_feeds_and_gate_after_outages(
    paper_database: tuple[Engine, Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, settings = paper_database
    _seed_warmup(engine)
    store, stream = CandleStore(engine), MarketStreamStore(engine)
    clock_ms = ANCHOR + 1000

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return _moment(clock_ms).astimezone(tz)

    monkeypatch.setattr(api, "datetime", Clock)
    monkeypatch.setattr(classifier, "datetime", Clock)
    monkeypatch.setattr(collector, "time_ns", lambda: clock_ms * 1_000_000)
    monkeypatch.setattr(repository, "time_ns", lambda: clock_ms * 1_000_000)
    monkeypatch.setattr(paper_soak, "time_ns", lambda: clock_ms * 1_000_000)
    # Virtual time advances in minutes/hours while real network IO takes seconds.
    monkeypatch.setattr(collector, "STREAM_RECEIPT_INTERVAL_SECONDS", 0)
    for runner in (collector, classifier):
        monkeypatch.setattr(runner, "get_settings", lambda: settings)
        monkeypatch.setattr(runner, "configure_logging", lambda _level: None)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")

    def snapshot_count() -> int:
        with Session(engine) as session:
            return session.scalar(select(func.count()).select_from(RegimeSnapshot))

    async def run(client: TestClient) -> None:
        nonlocal clock_ms
        connections: asyncio.Queue[ServerConnection] = asyncio.Queue()
        allow_rest = asyncio.Event()
        allow_rest.set()
        workers: list[asyncio.Task[None]] = []
        original_client = httpx.AsyncClient

        async def respond(request: httpx.Request) -> httpx.Response:
            await allow_rest.wait()
            assert request.method == "GET" and request.url.host == "fapi.binance.com"
            assert "x-mbx-apikey" not in request.headers and "signature" not in request.url.params
            if request.url.path == "/fapi/v1/time":
                return httpx.Response(200, json={"serverTime": clock_ms})
            assert request.url.path == "/fapi/v1/klines"
            params = request.url.params
            assert params["symbol"] in SYMBOLS
            step = INTERVAL_MS[params["interval"]]
            opens = range(int(params["startTime"]), int(params["endTime"]) + 1, step)[
                : int(params["limit"])
            ]
            assert opens and opens[-1] + step <= clock_ms
            return httpx.Response(200, json=[_rest_row(stamp, step) for stamp in opens])

        async def serve_connection(socket: ServerConnection) -> None:
            await connections.put(socket)
            await socket.wait_closed()

        monkeypatch.setattr(
            collector.httpx,
            "AsyncClient",
            lambda **kwargs: original_client(
                **kwargs, transport=httpx.MockTransport(respond), trust_env=False
            ),
        )

        def start() -> asyncio.Task[None]:
            task = asyncio.create_task(collector.run_collector())
            workers.append(task)
            return task

        async def stop(task: asyncio.Task[None]) -> None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

        async def await_ready(task: asyncio.Task[None]) -> None:
            async with asyncio.timeout(35):
                while True:
                    if task.done():
                        task.result()
                        pytest.fail("Collector exited before readiness")
                    if stream.health()["last_message_ms"] == clock_ms and all(
                        store.latest_open_ms(symbol, timeframe) == clock_ms // step * step - step
                        for symbol in SYMBOLS
                        for timeframe, step in INTERVAL_MS.items()
                    ):
                        break
                    await asyncio.sleep(0.01)
            assert client.get("/api/v1/health").status_code == 200

        async def bootstrap(socket: ServerConnection, task: asyncio.Task[None]) -> None:
            # The duplicate final and provisional frame are buffered during REST recovery.
            last_minute = clock_ms // MINUTE * MINUTE - MINUTE
            await socket.send(_frame("BTCUSDT", "1m", last_minute + MINUTE, closed=False))
            await socket.send(_frame("BTCUSDT", "1m", last_minute))
            await await_ready(task)

        async def tick(socket: ServerConnection, task: asyncio.Task[None]) -> None:
            nonlocal clock_ms
            before = clock_ms
            clock_ms += FIVE_MIN
            for symbol in sorted(SYMBOLS):
                for timeframe, step in INTERVAL_MS.items():
                    for stamp in range(before // step * step, clock_ms // step * step, step):
                        await socket.send(_frame(symbol, timeframe, stamp))
            await await_ready(task)

        async def observe(regime: str, confirmations: int, *, reset: bool = False) -> None:
            await classifier.run(once=True)
            result = client.get("/api/v1/market/regimes")
            assert result.status_code == 200
            for item in result.json()["symbols"].values():
                assert item["status"] == "READY" and item["regime"] == regime
                assert item["execution_enabled"] is False
                assert item["features"]["signal_allowed"] is False
                assert item["features"]["gate_state"]["confirmations"] == confirmations
                assert ("PROCESSING_GAP_RESET" in item["reasons"]) == reset
            sample = paper_soak.observe(client, 0, 0)
            assert sample.fully_ready
            assert all(item.regime == regime for item in sample.regimes.values())

        def unavailable(reason: str) -> None:
            assert client.get("/api/v1/health").status_code == 503
            result = client.get("/api/v1/market/regimes").json()
            assert all(
                item["status"] == "UNAVAILABLE" and item["reason"] == reason
                for item in result["symbols"].values()
            )
            sample = paper_soak.observe(client, 0, 0)
            assert not sample.market_ready and not sample.fully_ready

        async with serve(serve_connection, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            monkeypatch.setattr(collector, "combined_stream_url", lambda: f"ws://127.0.0.1:{port}")
            try:
                worker = start()
                socket = await asyncio.wait_for(connections.get(), 10)
                await bootstrap(socket, worker)
                await observe("TRANSITION", 1)
                await tick(socket, worker)
                await observe("TRANSITION", 2)
                await observe("TRANSITION", 2)  # Same close is idempotent.
                assert snapshot_count() == 4
                await tick(socket, worker)
                await observe("RANGE", 0)

                # Unexpected exchange closure: immediately fail closed, then recover a 6h gap.
                allow_rest.clear()
                await socket.close(code=1011)
                async with asyncio.timeout(10):
                    while stream.health()["status"] != "DISCONNECTED":
                        await asyncio.sleep(0.01)
                unavailable("MARKET_STREAM_DISCONNECTED")
                with pytest.raises(RegimeUnavailable, match="MARKET_STREAM_DISCONNECTED"):
                    await classifier.run(once=True)
                assert snapshot_count() == 6
                clock_ms = ANCHOR + 6 * HOUR + 1000
                allow_rest.set()
                socket = await asyncio.wait_for(connections.get(), 10)
                await bootstrap(socket, worker)
                await observe("TRANSITION", 1, reset=True)
                await tick(socket, worker)
                await observe("TRANSITION", 2)
                await tick(socket, worker)
                await observe("RANGE", 0)

                # Process restart after a longer outage: retain history and gate state.
                await stop(worker)
                unavailable("MARKET_STREAM_DISCONNECTED")
                clock_ms = ANCHOR + 24 * HOUR + 1000
                worker = start()
                socket = await asyncio.wait_for(connections.get(), 10)
                await bootstrap(socket, worker)
                await observe("TRANSITION", 1, reset=True)
                await tick(socket, worker)
                await observe("TRANSITION", 2)
                await tick(socket, worker)
                await observe("RANGE", 0)
                assert snapshot_count() == 18

                # Terminate the actual collector's lock-owning database backend.
                with engine.connect() as control:
                    owner = control.scalars(
                        text(
                            "SELECT pid FROM pg_locks WHERE locktype='advisory' AND granted "
                            "AND classid=1111576915 AND objid=1 AND objsubid=2 "
                            "AND database=(SELECT oid FROM pg_database "
                            "WHERE datname=current_database())"
                        )
                    ).one()
                    assert control.scalar(
                        text("SELECT pg_terminate_backend(:pid, 5000)"), {"pid": owner}
                    )
                await socket.send(_frame("BTCUSDT", "1m", clock_ms // MINUTE * MINUTE - MINUTE))
                with pytest.raises((WorkerLockLost, SQLAlchemyError)):
                    await asyncio.wait_for(worker, 10)
                clock_ms += 30_000
                unavailable("MARKET_STREAM_STALE")
                worker = start()
                socket = await asyncio.wait_for(connections.get(), 10)
                await bootstrap(socket, worker)
                await observe("RANGE", 0)
                assert snapshot_count() == 18
                await stop(worker)
                unavailable("MARKET_STREAM_DISCONNECTED")
            finally:
                for task in workers:
                    if not task.done():
                        await stop(task)

    with TestClient(api.create_app(settings=settings, engine=engine)) as client:
        asyncio.run(run(client))

    total_candles = 0
    for symbol in SYMBOLS:
        for timeframe, step in INTERVAL_MS.items():
            start_ms = ANCHOR - HISTORY_BARS[timeframe] * step
            end_ms = clock_ms // step * step
            with Session(engine) as session:
                bars = session.scalars(
                    select(Candle)
                    .where(Candle.symbol == symbol, Candle.timeframe == timeframe)
                    .order_by(Candle.open_time)
                ).all()
                assert [bar.open_time for bar in bars] == [
                    _moment(stamp) for stamp in range(start_ms, end_ms, step)
                ]
                total_candles += len(bars)
                assert all(
                    bar.is_final
                    and bar.open == bar.close == Decimal(100)
                    and bar.high == Decimal(101)
                    and bar.low == Decimal(99)
                    and bar.volume == Decimal(1)
                    and bar.quote_volume == Decimal(100)
                    and bar.trade_count == 1
                    for bar in bars
                )
    assert total_candles == 10_280
    assert snapshot_count() == 18


def test_paper_exact_audit_counts_missing_and_corrupt_snapshots(
    paper_database: tuple[Engine, Settings],
) -> None:
    engine, _ = paper_database
    start, end = ANCHOR, ANCHOR + HOUR
    bars = []
    for symbol in SYMBOLS:
        for timeframe, step in INTERVAL_MS.items():
            for stamp in range(start, end, step):
                bar = from_rest_row(symbol, timeframe, _rest_row(stamp, step), end)
                assert bar is not None
                bars.append(bar)
    CandleStore(engine).upsert_many(bars)

    def snapshot(symbol: str, close: int) -> RegimeSnapshot:
        return RegimeSnapshot(
            symbol=symbol,
            timeframe="5m",
            candle_open_time=_moment(close - FIVE_MIN),
            candle_close_time=_moment(close),
            classifier_version="rules-0.1",
            regime="TRANSITION",
            reasons=["FIXTURE"],
            features={
                "gate_state": GateState(last_processed_ms=close).as_dict(),
                "signal_allowed": False,
                "probability_calibrated": False,
                "source_15m_close_ms": close // 900_000 * 900_000,
                "source_1h_close_ms": close // HOUR * HOUR,
            },
        )

    with Session(engine) as session:
        for symbol in SYMBOLS:
            for close in range(start + FIVE_MIN, end + 1, FIVE_MIN):
                if symbol == "ETHUSDT" and close == end:
                    continue
                row = snapshot(symbol, close)
                if symbol == "BTCUSDT" and close == end:
                    row.features["source_1h_close_ms"] = end + HOUR
                session.add(row)
        session.commit()

    report = audit_coverage(engine, start, end)
    assert report["status"] == "GAP" and report["read_only"] is True
    assert report["isolation"] == "REPEATABLE READ"
    assert all(item["status"] == "READY" for item in report["candles"].values())
    btc = report["regimes"]["BTCUSDT"]
    eth = report["regimes"]["ETHUSDT"]
    assert btc["expected_snapshots"] == eth["expected_snapshots"] == 12
    assert btc["present_rows"] == 12 and btc["invalid_snapshot_count"] == 1
    assert eth["present_rows"] == 11 and eth["invalid_snapshot_count"] == 0
    assert btc["missing_valid_closes"] == eth["missing_valid_closes"] == 1
    assert btc["first_missing_close_ms"] == eth["first_missing_close_ms"] == end

    with Session(engine) as session:
        corrupt = session.scalar(
            select(RegimeSnapshot).where(
                RegimeSnapshot.symbol == "BTCUSDT", RegimeSnapshot.candle_close_time == _moment(end)
            )
        )
        assert corrupt is not None
        corrupt.features = snapshot("BTCUSDT", end).features
        session.add(snapshot("ETHUSDT", end))
        session.commit()

    complete = audit_coverage(engine, start, end)
    assert complete["status"] == "READY"
    assert sum(item["present_bars"] for item in complete["candles"].values()) == 154
    assert all(item["valid_snapshots"] == 12 for item in complete["regimes"].values())
    partial = audit_coverage(engine, start + 1000, end)
    assert partial["status"] == "INSUFFICIENT_INTERVAL"
    assert partial["candles"]["BTCUSDT/1h"]["required_bars"] == 0

    with Session(engine) as session:
        candle = session.get(Candle, ("ETHUSDT", "1m", _moment(start + MINUTE)))
        assert candle is not None
        session.delete(candle)
        session.commit()
    missing_candle = audit_coverage(engine, start, end)
    assert missing_candle["status"] == "GAP"
    eth_minutes = missing_candle["candles"]["ETHUSDT/1m"]
    assert eth_minutes["present_bars"] == 59
    assert eth_minutes["first_missing_open_ms"] == start + MINUTE
