"""Deterministic local PAPER monitoring without exchange access or wall-clock waits."""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest
from sqlalchemy import Engine

from baqs.market_data.schema import INTERVAL_MS, SYMBOLS
from baqs.operations import paper_soak
from baqs.operations.coverage import audit_coverage, complete_bounds
from baqs.regime.gate import GateState

ANCHOR = 1_735_689_600_000


class Clock:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.elapsed = 0.0
        self.offset_ms = 0
        monkeypatch.setattr(paper_soak, "monotonic", lambda: self.elapsed)
        monkeypatch.setattr(paper_soak, "time_ns", lambda: self.wall_ms * 1_000_000)
        monkeypatch.setattr(paper_soak, "sleep", self.sleep)

    @property
    def wall_ms(self) -> int:
        return ANCHOR + 1000 + round(self.elapsed * 1000) + self.offset_ms

    def sleep(self, seconds: float) -> None:
        self.elapsed += seconds


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).isoformat()


def _payload(path: str, now: int, *, ready: bool = True) -> tuple[int, dict]:
    if path == "/api/v1/health":
        return (200 if ready else 503), {
            "status": "DATA_READY" if ready else "DEGRADED",
            "database": "CONNECTED",
            "market_data": "READY" if ready else "UNAVAILABLE",
            "execution_enabled": False,
        }
    if path == "/api/v1/market/health":
        return 200, {
            "observed_at": _iso(now),
            "collector": {
                "status": "CONNECTED" if ready else "DISCONNECTED",
                "last_message_ms": now if ready else None,
            },
            "feeds": {
                symbol: {
                    tf: {
                        "status": "READY",
                        "latest_open_ms": now // step * step - step,
                        "gap_count": 0,
                    }
                    for tf, step in INTERVAL_MS.items()
                }
                for symbol in SYMBOLS
            },
            "execution_enabled": False,
        }
    assert path == "/api/v1/market/regimes"
    close = now // 300_000 * 300_000
    return 200, {
        "observed_at": _iso(now),
        "timeframe": "5m",
        "execution_enabled": False,
        "symbols": {
            symbol: {
                "status": "READY" if ready else "UNAVAILABLE",
                "symbol": symbol,
                "timeframe": "5m",
                "regime": "TRANSITION",
                "classifier_version": "rules-0.1",
                "candle_close_time": _iso(close),
                "execution_enabled": False,
                "features": {
                    "gate_state": GateState(last_processed_ms=close).as_dict(),
                    "signal_allowed": False,
                    "probability_calibrated": False,
                    "source_15m_close_ms": close // 900_000 * 900_000,
                    "source_1h_close_ms": close // 3_600_000 * 3_600_000,
                },
            }
            for symbol in SYMBOLS
        },
    }


def _client(handler) -> httpx.Client:
    return httpx.Client(base_url="http://127.0.0.1:8000", transport=httpx.MockTransport(handler))


def _rows(directory: Path) -> list[dict]:
    return [
        json.loads(line)
        for line in (directory / "samples.jsonl").read_text(encoding="utf-8").splitlines()
    ]


def test_capture_tracks_recovery_and_unresolved_incident(
    db_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    audit = Mock(return_value={"status": "READY", "read_only": True})
    monkeypatch.setattr(paper_soak, "audit_coverage", audit)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET" and request.url.host == "127.0.0.1"
        assert not request.headers.get("authorization")
        code, data = _payload(request.url.path, clock.wall_ms, ready=clock.elapsed in (0, 15))
        return httpx.Response(code, json=data)

    path = tmp_path / "report"
    with _client(handler) as client:
        summary = paper_soak.capture(
            client, db_engine, duration_seconds=25, poll_seconds=5, output_dir=path
        )
    assert clock.elapsed == 25
    assert summary["capture_status"] == "COMPLETE"
    assert summary["verification_status"] == "DEGRADED"
    assert summary["captured_samples"] == summary["planned_samples"] == 5
    assert summary["missed_samples"] == 0
    assert summary["sample_coverage_fraction"] == "1.000000"
    statistics = summary["observations"]
    market = statistics["market"]
    assert market["ready_samples"] == 2
    assert market["observed_ready_fraction"] == "0.400000"
    assert market["recoveries"] == [
        {
            "first_unavailable_elapsed_ms": 5000,
            "first_recovered_elapsed_ms": 15000,
            "observed_recovery_interval_ms": 10000,
        }
    ]
    assert market["unresolved_incident"] == {
        "first_unavailable_elapsed_ms": 20000,
        "last_observed_elapsed_ms": 20000,
        "observed_unavailable_interval_ms": 0,
    }
    assert statistics["feed_ready_fractions"]["ETHUSDT/1h"] == "1.000000"
    assert statistics["distinct_ready_5m_closes"] == {"BTCUSDT": 1, "ETHUSDT": 1}
    assert [row["fully_ready"] for row in _rows(path)] == [True, False, False, True, False]
    assert json.loads((path / "summary.json").read_text("utf-8")) == summary
    audit.assert_called_once_with(db_engine, ANCHOR + 1000, ANCHOR + 26_000)


def test_slow_probe_skips_elapsed_slots_without_a_burst(
    db_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    monkeypatch.setattr(paper_soak, "audit_coverage", lambda *_: {"status": "READY"})
    slowed = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal slowed
        if not slowed:
            clock.sleep(12)
            slowed = True
        code, data = _payload(request.url.path, clock.wall_ms)
        return httpx.Response(code, json=data)

    path = tmp_path / "report"
    with _client(handler) as client:
        summary = paper_soak.capture(
            client, db_engine, duration_seconds=25, poll_seconds=5, output_dir=path
        )
    assert summary["verification_status"] == "INCOMPLETE"
    assert summary["missed_samples"] == 1
    assert [row["slot"] for row in _rows(path)] == [0, 2, 3, 4]
    assert [row["elapsed_ms"] for row in _rows(path)] == [0, 12000, 15000, 20000]


def test_ready_requires_fully_ready_samples_and_complete_audit(
    db_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    monkeypatch.setattr(paper_soak, "audit_coverage", lambda *_: {"status": "READY"})

    def handler(request: httpx.Request) -> httpx.Response:
        code, data = _payload(request.url.path, clock.wall_ms)
        return httpx.Response(code, json=data)

    with _client(handler) as client:
        result = paper_soak.capture(
            client, db_engine, duration_seconds=10, poll_seconds=5, output_dir=tmp_path / "report"
        )
    assert result["verification_status"] == "READY"
    assert result["observations"]["market_and_classification"]["ready_samples"] == 2


@pytest.mark.parametrize("unsafe_field", ["root", "nested", "nested_malformed"])
def test_unsafe_response_stops_before_database_audit(
    db_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unsafe_field: str
) -> None:
    clock = Clock(monkeypatch)
    audit = Mock(side_effect=AssertionError("Unsafe service must not be audited"))
    monkeypatch.setattr(paper_soak, "audit_coverage", audit)
    paths = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        code, data = _payload(request.url.path, clock.wall_ms)
        if unsafe_field == "root" and request.url.path == "/api/v1/health":
            data["execution_enabled"] = True
        if unsafe_field.startswith("nested") and request.url.path == "/api/v1/market/regimes":
            data["symbols"]["ETHUSDT"]["features"]["signal_allowed"] = True
            if unsafe_field == "nested_malformed":
                del data["execution_enabled"]
        return httpx.Response(code, json=data)

    path = tmp_path / "report"
    with _client(handler) as client:
        summary = paper_soak.capture(
            client, db_engine, duration_seconds=25, poll_seconds=5, output_dir=path
        )
    assert summary["capture_status"] == "UNSAFE_RESPONSE"
    assert summary["verification_status"] == "UNAVAILABLE"
    assert summary["captured_samples"] == 1
    assert _rows(path)[0]["unsafe_response"]
    audit.assert_not_called()
    if unsafe_field == "root":
        assert paths == ["/api/v1/health"]


def test_database_and_transport_failures_are_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    Clock(monkeypatch)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/health":
            return httpx.Response(
                503,
                json={
                    "status": "DEGRADED",
                    "database": "UNAVAILABLE",
                    "market_data": "UNAVAILABLE",
                    "execution_enabled": False,
                },
            )
        if request.url.path == "/api/v1/market/health":
            return httpx.Response(
                503,
                json={"reason": "DATABASE_UNAVAILABLE", "execution_enabled": False},
            )
        raise httpx.ConnectError("fixture disconnected", request=request)

    with _client(handler) as client:
        sample = paper_soak.observe(client, 0, 0)
    assert sample.health_status == sample.collector_status == "DATABASE_UNAVAILABLE"
    assert not sample.fully_ready
    assert all(item.status == "DATABASE_UNAVAILABLE" for item in sample.feeds.values())
    assert all(item.status == "TRANSPORT_ERROR" for item in sample.regimes.values())


@pytest.mark.parametrize("corruption", ["stale", "future", "partial_close", "invalid_json"])
def test_malformed_or_stale_reports_cannot_be_ready(
    monkeypatch: pytest.MonkeyPatch, corruption: str
) -> None:
    clock = Clock(monkeypatch)

    def handler(request: httpx.Request) -> httpx.Response:
        code, data = _payload(request.url.path, clock.wall_ms)
        if request.url.path == "/api/v1/market/regimes":
            if corruption == "invalid_json":
                return httpx.Response(200, text="not JSON")
            if corruption == "stale":
                data["observed_at"] = _iso(clock.wall_ms - 300_000)
            if corruption == "future":
                data["symbols"]["BTCUSDT"]["candle_close_time"] = _iso(ANCHOR + 300_000)
            if corruption == "partial_close":
                data["symbols"]["BTCUSDT"]["candle_close_time"] = "2025-01-01T00:00:00.000100+00:00"
        return httpx.Response(code, json=data)

    with _client(handler) as client:
        sample = paper_soak.observe(client, 0, 0)
    assert sample.market_ready
    assert not sample.fully_ready
    assert sample.regimes["BTCUSDT"].status == "INVALID_RESPONSE"


def test_interruption_preserves_partial_ledger(
    db_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    monkeypatch.setattr(paper_soak, "audit_coverage", lambda *_: {"status": "READY"})

    def handler(request: httpx.Request) -> httpx.Response:
        if clock.elapsed >= 5:
            raise KeyboardInterrupt
        code, data = _payload(request.url.path, clock.wall_ms)
        return httpx.Response(code, json=data)

    path = tmp_path / "report"
    with _client(handler) as client:
        summary = paper_soak.capture(
            client, db_engine, duration_seconds=25, poll_seconds=5, output_dir=path
        )
    assert summary["capture_status"] == "INTERRUPTED"
    assert summary["verification_status"] == "INCOMPLETE"
    assert len(_rows(path)) == 1
    assert (path / "summary.json").exists()
    assert not (path / "summary.json.tmp").exists()


def test_clock_discontinuity_prevents_audit(
    db_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    audit = Mock(side_effect=AssertionError("Discontinuous clock cannot define audit window"))
    monkeypatch.setattr(paper_soak, "audit_coverage", audit)

    def handler(request: httpx.Request) -> httpx.Response:
        if clock.elapsed >= 5:
            clock.offset_ms = 10_000
        code, data = _payload(request.url.path, clock.wall_ms)
        return httpx.Response(code, json=data)

    with _client(handler) as client:
        summary = paper_soak.capture(
            client, db_engine, duration_seconds=10, poll_seconds=5, output_dir=tmp_path / "report"
        )
    assert summary["clock_discontinuity_detected"]
    assert summary["database_audit"]["reason"] == "CLOCK_DISCONTINUITY"
    audit.assert_not_called()


def test_complete_bounds_exclude_partial_intervals() -> None:
    assert complete_bounds(ANCHOR + 1000, ANCHOR + 121_000, 60_000) == (
        ANCHOR + 60_000,
        ANCHOR + 120_000,
    )
    assert complete_bounds(ANCHOR + 1000, ANCHOR + 50_000, 60_000) == (
        ANCHOR + 60_000,
        ANCHOR + 60_000,
    )
    assert complete_bounds(ANCHOR, ANCHOR + 120_000, 60_000) == (ANCHOR, ANCHOR + 120_000)


def test_exact_audit_requires_postgresql(db_engine: Engine) -> None:
    assert audit_coverage(db_engine, ANCHOR, ANCHOR + 3_600_000) == {
        "status": "UNAVAILABLE",
        "reason": "POSTGRESQL_REQUIRED",
    }


def test_output_path_must_be_new_before_network(db_engine: Engine, tmp_path: Path) -> None:
    handler = Mock(side_effect=AssertionError("Existing evidence must be preserved"))
    with _client(handler) as client, pytest.raises(FileExistsError):
        paper_soak.capture(
            client, db_engine, duration_seconds=10, poll_seconds=5, output_dir=tmp_path
        )
    handler.assert_not_called()
