"""End-to-end replay of public closed bars -> features -> regime -> persisted API state."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, delete, func, insert, select, update
from sqlalchemy.orm import Session

from baqs.api import create_app
from baqs.market_data.repository import MarketStreamStore
from baqs.models import Candle, RegimeSnapshot
from baqs.regime.rules import Candidate, RegimeUnavailable
from baqs.regime.service import RegimeResearchService
from baqs.settings import Settings

FIVE_MIN = 300_000
FIFTEEN_MIN = 900_000
HOUR = 3_600_000
ANCHOR_MS = int(datetime(2026, 11, 18, 12, 0, tzinfo=UTC).timestamp() * 1000)
CURRENT_CLOCK_MS = ANCHOR_MS + 2 * FIVE_MIN + 1000


def _bars(symbol: str, timeframe: str, start_ms: int, step: int, count: int) -> list[dict]:
    return [
        {
            "symbol": symbol,
            "timeframe": timeframe,
            "open_time": datetime.fromtimestamp((start_ms + i * step) / 1000, tz=UTC),
            "close_time": datetime.fromtimestamp((start_ms + (i + 1) * step) / 1000, tz=UTC),
            "open": Decimal(100),
            "high": Decimal(101),
            "low": Decimal(99),
            "close": Decimal(100),
            "volume": Decimal(1),
            "quote_volume": Decimal(100),
            "trade_count": 10,
            "is_final": True,
            "source": "REST",
        }
        for i in range(count)
    ]


@pytest.fixture
def full_history(db_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> Engine:
    # Includes future 5m rows relative to the first observation to test as-of filtering.
    rows = (
        _bars("BTCUSDT", "15m", ANCHOR_MS - 2920 * FIFTEEN_MIN, FIFTEEN_MIN, 2920)
        + _bars("BTCUSDT", "1h", ANCHOR_MS - 120 * HOUR, HOUR, 120)
        + _bars("BTCUSDT", "5m", ANCHOR_MS - 3 * FIVE_MIN, FIVE_MIN, 5)
    )
    with db_engine.begin() as connection:
        connection.execute(insert(Candle), rows)
    monkeypatch.setattr("baqs.market_data.repository.time_ns", lambda: CURRENT_CLOCK_MS * 1_000_000)
    MarketStreamStore(db_engine).record_message(CURRENT_CLOCK_MS)
    return db_engine


def test_no_sufficient_data_is_unavailable_not_transition(db_engine: Engine) -> None:
    service = RegimeResearchService(db_engine)
    with pytest.raises(RegimeUnavailable, match="5M_HISTORY"):
        service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1)
    latest = service.latest("BTCUSDT", clock_ms=ANCHOR_MS)
    assert latest["status"] == "UNAVAILABLE"
    assert latest["reason"] == "5M_HISTORY_NO_DATA"


def test_end_to_end_range_switch_requires_three_5m_closes(full_history: Engine) -> None:
    service = RegimeResearchService(full_history)
    outputs = []
    for i in range(3):
        close_ms = ANCHOR_MS + i * FIVE_MIN
        outputs.append(
            service.observe(
                "BTCUSDT",
                close_ms=close_ms,
                clock_ms=close_ms + 1000,
            )
        )
    assert [str(out["regime"]) for out in outputs] == [
        "TRANSITION",
        "TRANSITION",
        "RANGE",
    ]
    assert all(out["status"] == "READY" for out in outputs)
    assert all(out["features"]["candidate"] == "RANGE" for out in outputs)
    assert all(out["features"]["signal_allowed"] is False for out in outputs)
    assert outputs[-1]["features"]["gate_state"]["confirmations"] == 0
    assert "STATE_SWITCH_CONFIRMED" in outputs[-1]["reasons"]
    latest = service.latest(
        "BTCUSDT",
        clock_ms=ANCHOR_MS + 2 * FIVE_MIN + 1000,
    )
    assert latest["status"] == "READY"
    assert latest["regime"] == "RANGE"

    # Same as-of observation cannot create a second snapshot or double advance.
    again = service.observe(
        "BTCUSDT",
        close_ms=ANCHOR_MS + 2 * FIVE_MIN,
        clock_ms=ANCHOR_MS + 2 * FIVE_MIN + 1500,
    )
    assert again["regime"] == "RANGE"
    with Session(full_history) as session:
        assert session.scalar(select(func.count()).select_from(RegimeSnapshot)) == 3


def test_connection_bound_observation_commits_and_restores_gate(full_history: Engine) -> None:
    with full_history.connect() as connection:
        initial = RegimeResearchService(connection).observe(
            "BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1
        )
        assert not connection.in_transaction()
    with full_history.connect() as restarted:
        service = RegimeResearchService(restarted)
        assert service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 2) == initial
        resumed = service.observe(
            "BTCUSDT", close_ms=ANCHOR_MS + FIVE_MIN, clock_ms=ANCHOR_MS + FIVE_MIN + 1
        )
        assert resumed["features"]["gate_state"]["confirmations"] == 2
        assert not restarted.in_transaction()
    with Session(full_history) as session:
        assert session.scalar(select(func.count()).select_from(RegimeSnapshot)) == 2


def test_high_risk_recovery_survives_reloading_persisted_confirmations(
    full_history: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    candidate = Mock(
        side_effect=[
            Candidate("HIGH_RISK", ("TEST_HIGH_RISK",), {}),
            Candidate("RANGE", ("TEST_RANGE",), {}),
            Candidate("RANGE", ("TEST_RANGE",), {}),
            Candidate("RANGE", ("TEST_RANGE",), {}),
        ]
    )
    monkeypatch.setattr("baqs.regime.service.classify_candidate", candidate)

    outputs = []
    for i in range(4):
        close_ms = ANCHOR_MS + i * FIVE_MIN
        if i == 3:
            with full_history.begin() as connection:
                connection.execute(
                    insert(Candle),
                    _bars("BTCUSDT", "5m", close_ms - FIVE_MIN, FIVE_MIN, 1)
                    + _bars("BTCUSDT", "15m", ANCHOR_MS, FIFTEEN_MIN, 1),
                )
        service = RegimeResearchService(full_history)
        observation = service.observe("BTCUSDT", close_ms=close_ms, clock_ms=close_ms + 1)
        outputs.append(observation)
        # Rereading a persisted observation must not advance its confirmations.
        restored = RegimeResearchService(full_history).observe(
            "BTCUSDT", close_ms=close_ms, clock_ms=close_ms + 2
        )
        assert restored == observation
        if i >= 2:
            assert service.latest("BTCUSDT", clock_ms=close_ms + 2) == observation

    assert [row["regime"] for row in outputs] == ["HIGH_RISK", "HIGH_RISK", "HIGH_RISK", "RANGE"]
    gate_states = [row["features"]["gate_state"] for row in outputs]
    assert [state["confirmations"] for state in gate_states] == [0, 1, 2, 0]
    assert [state["pending"] for state in gate_states] == [None, "RANGE", "RANGE", None]
    assert "HIGH_RISK_IMMEDIATE" in outputs[0]["reasons"]
    assert "COOLDOWN_ACTIVE" in outputs[1]["reasons"]
    assert "STATE_SWITCH_CONFIRMED" in outputs[-1]["reasons"]
    assert candidate.call_count == 4
    with Session(full_history) as session:
        assert session.scalar(select(func.count()).select_from(RegimeSnapshot)) == 4


def test_older_replay_after_newer_snapshot_rejected(full_history: Engine) -> None:
    service = RegimeResearchService(full_history)
    service.observe(
        "BTCUSDT",
        close_ms=ANCHOR_MS + FIVE_MIN,
        clock_ms=ANCHOR_MS + FIVE_MIN + 1,
    )
    with pytest.raises(RegimeUnavailable, match="OUT_OF_ORDER"):
        service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1)


def test_injected_future_15m_candle_never_enters_past_asof(full_history: Engine) -> None:
    future_end = ANCHOR_MS + FIFTEEN_MIN
    with full_history.begin() as connection:
        connection.execute(insert(Candle), _bars("BTCUSDT", "15m", ANCHOR_MS, FIFTEEN_MIN, 1))
    service = RegimeResearchService(full_history)
    with Session(full_history) as session:
        loaded = service._load(session, "BTCUSDT", "15m", ANCHOR_MS, 2920)
    assert loaded[-1].close_ms == ANCHOR_MS
    assert loaded[-1].close_ms < future_end
    assert (
        service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1)["features"][
            "source_15m_close_ms"
        ]
        == ANCHOR_MS
    )


def test_missing_historical_candle_fails_closed(full_history: Engine) -> None:
    with full_history.begin() as connection:
        connection.execute(
            delete(Candle).where(
                Candle.symbol == "BTCUSDT",
                Candle.timeframe == "15m",
                Candle.open_time
                == datetime.fromtimestamp((ANCHOR_MS - 100 * FIFTEEN_MIN) / 1000, tz=UTC),
            )
        )
    with pytest.raises(RegimeUnavailable, match="15M_HISTORY"):
        RegimeResearchService(full_history).observe(
            "BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1
        )


def test_regime_api_is_read_only_and_stale_snapshots_unavailable(full_history: Engine) -> None:
    service = RegimeResearchService(full_history)
    service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1)
    app = create_app(
        settings=Settings(_env_file=None, database_url="sqlite:///:memory:"),
        engine=full_history,
    )
    with TestClient(app) as client:
        result = client.get("/api/v1/market/regimes")
        assert result.status_code == 200
        assert result.json()["execution_enabled"] is False
        assert result.json()["symbols"]["BTCUSDT"]["status"] == "UNAVAILABLE"
        assert result.json()["symbols"]["ETHUSDT"]["status"] == "UNAVAILABLE"
        assert all(
            list(operations) == ["get"]
            for operations in client.get("/openapi.json").json()["paths"].values()
        )


def test_missing_quote_volume_metadata_fails_closed(full_history: Engine) -> None:
    target_open = datetime.fromtimestamp(
        (ANCHOR_MS - 100 * FIFTEEN_MIN) / 1000,
        tz=UTC,
    )
    with full_history.begin() as connection:
        connection.execute(
            update(Candle)
            .where(
                Candle.symbol == "BTCUSDT",
                Candle.timeframe == "15m",
                Candle.open_time == target_open,
            )
            .values(quote_volume=None)
        )
    with pytest.raises(RegimeUnavailable, match="15M_HISTORY_GAP"):
        RegimeResearchService(full_history).observe(
            "BTCUSDT",
            close_ms=ANCHOR_MS,
            clock_ms=ANCHOR_MS + 1,
        )


def test_untrusted_candle_source_fails_closed(full_history: Engine) -> None:
    target_open = datetime.fromtimestamp(
        (ANCHOR_MS - 100 * FIFTEEN_MIN) / 1000,
        tz=UTC,
    )
    with full_history.begin() as connection:
        connection.execute(
            update(Candle)
            .where(
                Candle.symbol == "BTCUSDT",
                Candle.timeframe == "15m",
                Candle.open_time == target_open,
            )
            .values(source="FIXTURE")
        )
    with pytest.raises(RegimeUnavailable, match="15M_HISTORY_GAP"):
        RegimeResearchService(full_history).observe(
            "BTCUSDT",
            close_ms=ANCHOR_MS,
            clock_ms=ANCHOR_MS + 1,
        )


def test_corrupt_gate_state_fails_closed_on_latest_and_duplicate(full_history: Engine) -> None:
    service = RegimeResearchService(full_history)
    service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1)
    with Session(full_history) as session:
        snapshot = session.scalar(select(RegimeSnapshot))
        assert snapshot is not None
        features = dict(snapshot.features)
        gate_state = dict(features["gate_state"])
        gate_state["last_processed_ms"] = 1
        features["gate_state"] = gate_state
        snapshot.features = features
        session.commit()

    latest = service.latest("BTCUSDT", clock_ms=ANCHOR_MS + 1000)
    assert latest["status"] == "UNAVAILABLE"
    assert latest["reason"] == "CORRUPT_PERSISTED_GATE_STATE"
    with pytest.raises(RegimeUnavailable, match="CORRUPT_PERSISTED_GATE_STATE"):
        service.observe("BTCUSDT", close_ms=ANCHOR_MS, clock_ms=ANCHOR_MS + 1000)


def test_ready_history_without_snapshot_is_still_unavailable(full_history: Engine) -> None:
    latest = RegimeResearchService(full_history).latest(
        "BTCUSDT",
        clock_ms=ANCHOR_MS + 2 * FIVE_MIN + 1000,
    )
    assert latest["status"] == "UNAVAILABLE"
    assert latest["reason"] == "NO_CLASSIFICATION"


def test_previous_snapshot_is_unavailable_when_a_new_5m_bar_has_closed(
    full_history: Engine,
) -> None:
    service = RegimeResearchService(full_history)
    service.observe("BTCUSDT", close_ms=ANCHOR_MS + FIVE_MIN, clock_ms=ANCHOR_MS + FIVE_MIN)
    latest = service.latest("BTCUSDT", clock_ms=CURRENT_CLOCK_MS)
    assert latest["status"] == "UNAVAILABLE"
    assert latest["reason"] == "STALE_CLASSIFICATION"


def test_current_regime_api_fails_closed_on_disconnected_or_stale_stream(
    full_history: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Mock(wraps=datetime)
    clock.now.return_value = datetime.fromtimestamp(CURRENT_CLOCK_MS / 1000, tz=UTC)
    monkeypatch.setattr("baqs.api.datetime", clock)
    service = RegimeResearchService(full_history)
    service.observe("BTCUSDT", close_ms=ANCHOR_MS + 2 * FIVE_MIN, clock_ms=CURRENT_CLOCK_MS)
    stream = MarketStreamStore(full_history)
    api = create_app(
        settings=Settings(_env_file=None, database_url="sqlite:///:memory:"),
        engine=full_history,
    )
    with TestClient(api) as client:

        def current() -> dict[str, object]:
            response = client.get("/api/v1/market/regimes")
            assert response.status_code == 200
            assert response.json()["execution_enabled"] is False
            return response.json()["symbols"]["BTCUSDT"]

        assert current()["status"] == "READY"
        for receipt_ms, reason in [
            (None, "MARKET_STREAM_DISCONNECTED"),
            (CURRENT_CLOCK_MS - 30_000, "MARKET_STREAM_STALE"),
        ]:
            stream.record_message(receipt_ms)
            result = current()
            assert result["status"] == "UNAVAILABLE"
            assert result["reason"] == reason
            assert "regime" not in result
        stream.record_message(CURRENT_CLOCK_MS)
        assert current()["status"] == "READY"

        with full_history.begin() as connection:
            connection.execute(
                delete(Candle).where(
                    Candle.symbol == "BTCUSDT",
                    Candle.timeframe == "15m",
                    Candle.open_time
                    == datetime.fromtimestamp((ANCHOR_MS - 100 * FIFTEEN_MIN) / 1000, tz=UTC),
                )
            )
        assert current()["reason"] == "15M_HISTORY_GAP"
        assert current()["status"] == "UNAVAILABLE"


def test_current_observation_waits_for_connected_stream(full_history: Engine) -> None:
    service = RegimeResearchService(full_history)
    stream = MarketStreamStore(full_history)
    stream.record_message(None)
    with pytest.raises(RegimeUnavailable, match="MARKET_STREAM_DISCONNECTED"):
        service.observe_current("BTCUSDT", clock_ms=CURRENT_CLOCK_MS)
    with Session(full_history) as session:
        assert session.scalar(select(func.count()).select_from(RegimeSnapshot)) == 0

    stream.record_message(CURRENT_CLOCK_MS)
    assert service.observe_current("BTCUSDT", clock_ms=CURRENT_CLOCK_MS)["status"] == "READY"
