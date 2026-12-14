"""As-of acceptance for historical regime observations."""

from collections import Counter, deque
from datetime import date, timedelta
from decimal import Decimal

import pytest

from baqs.indicators import compute_features
from baqs.market_data.schema import INTERVAL_MS, SYMBOLS, FinalCandle
from baqs.market_data.vision_archive import ArchivedKline, ArchiveKey
from baqs.operations.archive_regime_replay import iter_regime_observations, required_warmup_archives
from baqs.operations.archive_replay import ReplayTick
from baqs.regime.gate import GateState, advance
from baqs.regime.rules import RegimeUnavailable, classify_candidate
from baqs.regime.service import REQUIRED

DAY = date(2026, 12, 12)
START = ArchiveKey("BTCUSDT", "5m", DAY).start_ms


def candle(symbol, timeframe, close_ms):
    step = INTERVAL_MS[timeframe]
    index = (close_ms - START) // step
    price = Decimal(100) + Decimal(index % 137) / 100
    volume = Decimal(1 + index % 17)
    return FinalCandle(
        symbol,
        timeframe,
        close_ms - step,
        close_ms,
        price,
        price + 1,
        price - 1,
        price,
        volume,
        price * volume,
        1,
        "REST",
    )


@pytest.fixture
def warmup():
    return {
        (symbol, timeframe): deque(
            candle(symbol, timeframe, START - offset * INTERVAL_MS[timeframe])
            for offset in range(count - 1, -1, -1)
        )
        for symbol in sorted(SYMBOLS)
        for timeframe, count in REQUIRED.items()
    }


def replay_ticks(count):
    return [
        ReplayTick(
            boundary,
            tuple(
                ArchivedKline(candle(symbol, timeframe, boundary), Decimal(0), Decimal(0))
                for symbol in sorted(SYMBOLS)
                for timeframe in REQUIRED
                if boundary % INTERVAL_MS[timeframe] == 0
            ),
        )
        for boundary in range(
            START + INTERVAL_MS["5m"], START + (count + 1) * INTERVAL_MS["5m"], INTERVAL_MS["5m"]
        )
    ]


def test_warmup_manifest_stops_at_the_previous_utc_day():
    keys = list(required_warmup_archives(DAY))
    assert Counter(key.timeframe for key in keys) == {"5m": 2, "15m": 62, "1h": 10}
    assert max(key.day for key in keys) == DAY - timedelta(days=1)
    assert min(key.day for key in keys) == DAY - timedelta(days=31)
    assert len(keys) == len(set(keys)) == 74


def test_observations_match_production_windows_and_exclude_future_ticks(warmup):
    ticks = replay_ticks(12)
    early = list(iter_regime_observations(ticks[:2], warmup))
    observed = list(iter_regime_observations(ticks, warmup))
    assert early == observed[:4]
    assert len(observed) == 24
    assert observed[0].source_15m_close_ms == observed[0].source_1h_close_ms == START
    assert observed[4].source_15m_close_ms == START + INTERVAL_MS["15m"]
    assert observed[-1].source_1h_close_ms == START + INTERVAL_MS["1h"]

    states = {symbol: GateState() for symbol in SYMBOLS}
    for item in (observed[0], observed[1], observed[2], observed[3]):
        bars15 = tuple(warmup[item.symbol, "15m"])
        bars1h = tuple(warmup[item.symbol, "1h"])
        expected = classify_candidate(bars15, compute_features(bars15), compute_features(bars1h))
        transition = advance(states[item.symbol], expected.regime, item.close_ms)
        assert item.candidate == expected.regime
        assert item.metrics == expected.metrics
        assert item.gate_state == transition.state
        states[item.symbol] = transition.state

    last = observed[-1]
    bars = {}
    for timeframe in ("15m", "1h"):
        released = [
            bar.candle
            for tick in ticks
            for bar in tick.bars
            if bar.candle.symbol == last.symbol and bar.candle.timeframe == timeframe
        ]
        bars[timeframe] = (list(warmup[last.symbol, timeframe]) + released)[-REQUIRED[timeframe] :]
    expected = classify_candidate(
        bars["15m"], compute_features(bars["15m"]), compute_features(bars["1h"])
    )
    assert last.candidate == expected.regime
    assert last.metrics == expected.metrics


def test_future_archive_bar_aborts_before_an_observation(warmup):
    first, second = replay_ticks(2)
    future = ReplayTick(first.as_of_ms, second.bars)
    with pytest.raises(RegimeUnavailable, match="FUTURE_REPLAY_CANDLE"):
        next(iter_regime_observations([future], warmup))


def test_short_warmup_is_unavailable_before_classification(warmup):
    warmup["BTCUSDT", "15m"].popleft()
    with pytest.raises(RegimeUnavailable, match="BTCUSDT_15m_REPLAY_HISTORY_INCOMPLETE"):
        next(iter_regime_observations(replay_ticks(1), warmup))
