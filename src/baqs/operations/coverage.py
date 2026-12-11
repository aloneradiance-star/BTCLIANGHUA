"""Exact persisted coverage of a completed PAPER observation interval."""

from datetime import UTC, datetime

from sqlalchemy import Connection, Engine, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from baqs.market_data.repository import CandleStore
from baqs.market_data.schema import INTERVAL_MS, SYMBOLS
from baqs.models import RegimeSnapshot
from baqs.operations.soak_binding import binding_present
from baqs.regime.gate import FIVE_MIN_MS, GateState
from baqs.regime.rules import REGIME_VERSION


def complete_bounds(start_ms: int, end_ms: int, step: int) -> tuple[int, int]:
    """Only intervals whose open and exclusive close are inside the run."""
    start = (start_ms + step - 1) // step * step
    return start, max(start, end_ms // step * step)


def _utc(stamp: int) -> datetime:
    return datetime.fromtimestamp(stamp / 1000, UTC)


def _valid_snapshot(snapshot: RegimeSnapshot, close_ms: int) -> bool:
    features = snapshot.features
    if not isinstance(features, dict):
        return False
    try:
        gate = GateState.from_dict(features.get("gate_state"))
    except ValueError:
        return False
    return (
        snapshot.candle_close_time == _utc(close_ms)
        and snapshot.candle_open_time == _utc(close_ms - FIVE_MIN_MS)
        and gate.last_processed_ms == close_ms
        and gate.current == snapshot.regime
        and features.get("signal_allowed") is False
        and features.get("probability_calibrated") is False
        and features.get("source_15m_close_ms") == close_ms // 900_000 * 900_000
        and features.get("source_1h_close_ms") == close_ms // 3_600_000 * 3_600_000
    )


def _snapshot_coverage(
    connection: Connection, symbol: str, start_ms: int, end_ms: int
) -> dict[str, object]:
    start, end = complete_bounds(start_ms, end_ms, FIVE_MIN_MS)
    expected = set(range(start + FIVE_MIN_MS, end + 1, FIVE_MIN_MS))
    valid: set[int] = set()
    invalid = 0
    with Session(connection) as session:
        rows = session.scalars(
            select(RegimeSnapshot)
            .where(
                RegimeSnapshot.symbol == symbol,
                RegimeSnapshot.timeframe == "5m",
                RegimeSnapshot.classifier_version == REGIME_VERSION,
                RegimeSnapshot.candle_close_time > _utc(start),
                RegimeSnapshot.candle_close_time <= _utc(end),
            )
            .order_by(RegimeSnapshot.candle_close_time)
        ).all()
        for row in rows:
            close_ms = int(row.candle_close_time.timestamp() * 1000)
            if close_ms in expected and close_ms not in valid and _valid_snapshot(row, close_ms):
                valid.add(close_ms)
            else:
                invalid += 1
    missing = expected - valid
    status = "INSUFFICIENT_INTERVAL" if not expected else "READY"
    if missing or invalid:
        status = "GAP"
    return {
        "status": status,
        "window_start_ms": start,
        "window_end_ms": end,
        "expected_snapshots": len(expected),
        "present_rows": len(rows),
        "valid_snapshots": len(valid),
        "missing_valid_closes": len(missing),
        "first_missing_close_ms": min(missing) if missing else None,
        "invalid_snapshot_count": invalid,
        "classifier_version": REGIME_VERSION,
    }


def audit_coverage(
    engine: Engine, start_ms: int, end_ms: int, *, binding_key: int | None = None
) -> dict[str, object]:
    """Read one PostgreSQL snapshot; never change monitored database rows."""
    if engine.dialect.name != "postgresql":
        return {"status": "UNAVAILABLE", "reason": "POSTGRESQL_REQUIRED"}
    if not 0 <= start_ms < end_ms <= start_ms + 7 * 86_400_000:
        return {"status": "UNAVAILABLE", "reason": "INVALID_AUDIT_WINDOW"}

    candles: dict[str, dict[str, object]] = {}
    regimes: dict[str, dict[str, object]] = {}
    try:
        with engine.connect() as connection:
            connection.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            connection.execute(text("SET LOCAL statement_timeout = '15s'"))
            if connection.scalar(text("SHOW transaction_read_only")) != "on":
                return {"status": "UNAVAILABLE", "reason": "READ_ONLY_NOT_CONFIRMED"}
            if binding_key is not None and not binding_present(connection, binding_key):
                return {"status": "UNAVAILABLE", "reason": "DATABASE_BINDING_UNVERIFIED"}
            store = CandleStore(connection)
            for symbol in sorted(SYMBOLS):
                for timeframe, step in INTERVAL_MS.items():
                    start, end = complete_bounds(start_ms, end_ms, step)
                    count = (end - start) // step
                    if count:
                        report = store.history_readiness(
                            symbol, timeframe, end, required_bars=count, require_latest=False
                        )
                    else:
                        report = {
                            "status": "INSUFFICIENT_INTERVAL",
                            "required_bars": 0,
                            "present_bars": 0,
                        }
                    candles[f"{symbol}/{timeframe}"] = {
                        **report,
                        "window_start_ms": start,
                        "window_end_ms": end,
                    }
                regimes[symbol] = _snapshot_coverage(connection, symbol, start_ms, end_ms)
            if binding_key is not None and not binding_present(connection, binding_key):
                return {"status": "UNAVAILABLE", "reason": "DATABASE_BINDING_UNVERIFIED"}
    except (SQLAlchemyError, OSError):
        return {"status": "UNAVAILABLE", "reason": "DATABASE_AUDIT_FAILED"}

    statuses = [item["status"] for item in (*candles.values(), *regimes.values())]
    status = "READY"
    if any(value not in {"READY", "INSUFFICIENT_INTERVAL"} for value in statuses):
        status = "GAP"
    elif "INSUFFICIENT_INTERVAL" in statuses:
        status = "INSUFFICIENT_INTERVAL"
    return {
        "status": status,
        "read_only": True,
        "isolation": "REPEATABLE READ",
        "database_binding_status": "MATCHED" if binding_key is not None else "NOT_CHECKED",
        "candles": candles,
        "regimes": regimes,
    }
