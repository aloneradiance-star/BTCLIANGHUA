"""Immutable public funding storage and exact-window completeness manifests."""

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256

from sqlalchemy import select, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from baqs.market_data.schema import (
    SYMBOLS,
    FundingConflict,
    FundingGap,
    FundingRateRecord,
    InvalidCandle,
)
from baqs.models import FundingCoverageRecord, FundingRate

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND = timedelta(milliseconds=1)
_DIRECT_SOURCE = "BINANCE_PUBLIC_FAPI_FUNDING_RATE"


def _datetime(timestamp_ms: int) -> datetime:
    return _EPOCH + timestamp_ms * _MILLISECOND


def _milliseconds(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return (value - _EPOCH) // _MILLISECOND


def _fingerprint(record: FundingRateRecord) -> str:
    return sha256("|".join(map(str, record.fingerprint())).encode("utf-8")).hexdigest()


def _window_source(records: Sequence[FundingRateRecord]) -> str:
    sources = {record.source for record in records}
    if len(sources) > 1:
        return "MIXED_PUBLIC_FUNDING_SOURCES"
    return next(iter(sources), _DIRECT_SOURCE)


@dataclass(frozen=True, slots=True)
class FundingWindowSnapshot:
    symbol: str
    start_ms: int
    end_ms: int
    events: tuple[FundingRateRecord, ...]
    expected_timestamps_ms: tuple[int, ...]
    expected_event_fingerprints: tuple[str, ...]
    complete: bool
    source: str


class FundingStore:
    """Stores exact exchange funding observations and immutable completeness manifests."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    @contextmanager
    def _write_session(self) -> Iterator[Session]:
        with Session(self.engine) as session, session.begin():
            # Serialize inserts and certification so neither can miss another writer's window.
            if self.engine.dialect.name == "postgresql":
                session.execute(text("LOCK TABLE funding_coverage IN SHARE ROW EXCLUSIVE MODE"))
            elif self.engine.dialect.name == "sqlite":
                # Claim SQLite's writer lock without changing any rows.
                session.execute(text("UPDATE funding_coverage SET complete = complete WHERE 0"))
            yield session

    def upsert_many(self, records: Sequence[FundingRateRecord]) -> list[str]:
        """Idempotently persist a batch; same-time Regular/Special events remain distinct."""
        with self._write_session() as session:
            return self._upsert_many(session, records)

    @staticmethod
    def _upsert_many(session: Session, records: Sequence[FundingRateRecord]) -> list[str]:
        ordered = sorted(records, key=lambda record: (record.funding_time_ms, record.rate_type))
        keys = [(record.symbol, record.funding_time_ms, record.rate_type) for record in ordered]
        if len(keys) != len(set(keys)):
            raise FundingConflict("Duplicate funding event key in one batch")
        outcomes: list[str] = []
        inserted: list[tuple[FundingRate, FundingRateRecord]] = []
        for record in ordered:
            funding_time = _datetime(record.funding_time_ms)
            existing = session.get(
                FundingRate,
                (
                    record.symbol,
                    funding_time,
                    record.rate_type,
                ),
            )
            if existing is None:
                certified = session.scalar(
                    select(FundingCoverageRecord.symbol)
                    .where(
                        FundingCoverageRecord.symbol == record.symbol,
                        FundingCoverageRecord.complete.is_(True),
                        FundingCoverageRecord.start_time <= funding_time,
                        FundingCoverageRecord.end_time > funding_time,
                    )
                    .limit(1)
                )
                if certified is not None:
                    raise FundingConflict("New event falls inside a certified funding window")
                row = FundingRate(
                    symbol=record.symbol,
                    funding_time=funding_time,
                    rate_type=record.rate_type,
                    funding_rate=record.funding_rate,
                    mark_price=record.mark_price,
                    source=record.source,
                )
                session.add(row)
                inserted.append((row, record))
                outcomes.append("CREATED")
                continue
            if (
                existing.funding_rate != record.funding_rate
                or existing.mark_price != record.mark_price
                or existing.source != record.source
            ):
                raise FundingConflict(
                    "Funding event conflicts with immutable persisted source data"
                )
            outcomes.append("DUPLICATE")
        session.flush()
        for row, record in inserted:
            # A NUMERIC column can round a value when it is written.
            session.refresh(row, ["funding_rate", "mark_price"])
            if row.funding_rate != record.funding_rate or row.mark_price != record.mark_price:
                raise FundingGap("Database could not store funding rate or mark price exactly")
        return outcomes

    def upsert(self, record: FundingRateRecord) -> str:
        return self.upsert_many([record])[0]

    @staticmethod
    def _row_record(row: FundingRate) -> FundingRateRecord:
        if row.funding_time.microsecond % 1000:
            raise FundingGap("Persisted funding timestamp is not an exact millisecond")
        try:
            return FundingRateRecord(
                symbol=row.symbol,
                funding_time_ms=_milliseconds(row.funding_time),
                funding_rate=row.funding_rate,
                mark_price=row.mark_price,
                rate_type=row.rate_type,
                source=row.source,
            )
        except InvalidCandle as exc:
            raise FundingGap("Invalid persisted funding record") from exc

    def complete_window(
        self,
        symbol: str,
        start_ms: int,
        end_ms: int,
        records: Sequence[FundingRateRecord],
    ) -> str:
        """Certify a half-open window only after stored events match source fingerprints."""
        with self._write_session() as session:
            return self._complete_window(session, symbol, start_ms, end_ms, records)

    def persist_complete_window(
        self,
        symbol: str,
        start_ms: int,
        end_ms: int,
        records: Sequence[FundingRateRecord],
    ) -> list[str]:
        """Persist a fetched batch and certify its exact window in one transaction."""
        with self._write_session() as session:
            outcomes = self._upsert_many(session, records)
            self._complete_window(session, symbol, start_ms, end_ms, records)
            return outcomes

    def _complete_window(
        self,
        session: Session,
        symbol: str,
        start_ms: int,
        end_ms: int,
        records: Sequence[FundingRateRecord],
    ) -> str:
        if (
            symbol not in SYMBOLS
            or type(start_ms) is not int
            or type(end_ms) is not int
            or start_ms < 0
            or end_ms <= start_ms
            or start_ms % 60_000
            or end_ms % 60_000
        ):
            raise ValueError("Funding coverage window must be a valid 1m-aligned UTC interval")
        ordered = sorted(records, key=lambda record: (record.funding_time_ms, record.rate_type))
        if any(
            record.symbol != symbol or not start_ms <= record.funding_time_ms < end_ms
            for record in ordered
        ):
            raise FundingGap("Funding record is outside the requested symbol/window")
        keys = [(record.funding_time_ms, record.rate_type) for record in ordered]
        if len(keys) != len(set(keys)):
            raise FundingConflict("Duplicate funding event key in coverage window")

        start, end = _datetime(start_ms), _datetime(end_ms)
        expected_times = [record.funding_time_ms for record in ordered]
        expected_fingerprints = [_fingerprint(record) for record in ordered]
        source = _window_source(ordered)
        rows = session.scalars(
            select(FundingRate)
            .where(
                FundingRate.symbol == symbol,
                FundingRate.funding_time >= start,
                FundingRate.funding_time < end,
            )
            .order_by(FundingRate.funding_time, FundingRate.rate_type)
        ).all()
        stored = [self._row_record(row) for row in rows]
        stored_fingerprints = [_fingerprint(record) for record in stored]
        if stored_fingerprints != expected_fingerprints:
            raise FundingGap("Persisted funding events do not match complete source response")

        coverage = session.get(FundingCoverageRecord, (symbol, start, end))
        if coverage is not None:
            if coverage.complete:
                if (
                    coverage.expected_timestamps_ms != expected_times
                    or coverage.expected_event_fingerprints != expected_fingerprints
                ):
                    raise FundingConflict("Existing complete funding manifest conflicts")
                return "DUPLICATE"
            coverage.expected_timestamps_ms = expected_times
            coverage.expected_event_fingerprints = expected_fingerprints
            coverage.event_count = len(ordered)
            coverage.complete = True
            coverage.source = source
        else:
            session.add(
                FundingCoverageRecord(
                    symbol=symbol,
                    start_time=start,
                    end_time=end,
                    expected_timestamps_ms=expected_times,
                    expected_event_fingerprints=expected_fingerprints,
                    event_count=len(ordered),
                    complete=True,
                    source=source,
                )
            )
        return "CREATED"

    def coverage_readiness(
        self, symbol: str, start_ms: int, end_ms: int, *, require_minute_aligned: bool = False
    ) -> dict[str, object]:
        if (
            symbol not in SYMBOLS
            or type(start_ms) is not int
            or type(end_ms) is not int
            or start_ms < 0
            or end_ms <= start_ms
            or start_ms % 60_000
            or end_ms % 60_000
        ):
            raise ValueError("Invalid funding readiness window")
        start, end = _datetime(start_ms), _datetime(end_ms)
        with Session(self.engine) as session:
            coverage = session.get(FundingCoverageRecord, (symbol, start, end))
            if coverage is None:
                return {
                    "status": "NO_COVERAGE",
                    "symbol": symbol,
                    "start_ms": start_ms,
                    "end_ms": end_ms,
                }
            if not coverage.complete:
                return {
                    "status": "INCOMPLETE",
                    "symbol": symbol,
                    "event_count": coverage.event_count,
                }
            rows = session.scalars(
                select(FundingRate)
                .where(
                    FundingRate.symbol == symbol,
                    FundingRate.funding_time >= start,
                    FundingRate.funding_time < end,
                )
                .order_by(FundingRate.funding_time, FundingRate.rate_type)
            ).all()
            try:
                stored = [self._row_record(row) for row in rows]
                actual_times = [record.funding_time_ms for record in stored]
                matches = (
                    actual_times == coverage.expected_timestamps_ms
                    and [_fingerprint(record) for record in stored]
                    == coverage.expected_event_fingerprints
                    and len(rows) == coverage.event_count
                )
            except FundingGap:
                matches = False
                actual_times = []
            if not matches:
                return {
                    "status": "GAP",
                    "symbol": symbol,
                    "expected_events": coverage.event_count,
                    "present_events": len(rows),
                }
            off_minute_count = sum(timestamp % 60_000 != 0 for timestamp in actual_times)
            status = "OFF_MINUTE_EVENTS" if require_minute_aligned and off_minute_count else "READY"
            return {
                "status": status,
                "symbol": symbol,
                "start_ms": start_ms,
                "end_ms": end_ms,
                "event_count": len(rows),
                "off_minute_event_count": off_minute_count,
                "expected_timestamps_ms": actual_times,
                "source": _window_source(stored),
            }

    def load_window(self, symbol: str, start_ms: int, end_ms: int) -> FundingWindowSnapshot:
        """Return funding events only after verifying coverage and fingerprints atomically."""
        start, end = _datetime(start_ms), _datetime(end_ms)
        with Session(self.engine) as session:
            coverage = session.get(FundingCoverageRecord, (symbol, start, end))
            if coverage is None or not coverage.complete:
                raise FundingGap("Funding window has no complete coverage manifest")
            rows = session.scalars(
                select(FundingRate)
                .where(
                    FundingRate.symbol == symbol,
                    FundingRate.funding_time >= start,
                    FundingRate.funding_time < end,
                )
                .order_by(FundingRate.funding_time, FundingRate.rate_type)
            ).all()
            records = tuple(self._row_record(row) for row in rows)
            times = tuple(record.funding_time_ms for record in records)
            fingerprints = tuple(_fingerprint(record) for record in records)
            if (
                list(times) != coverage.expected_timestamps_ms
                or list(fingerprints) != coverage.expected_event_fingerprints
                or len(records) != coverage.event_count
            ):
                raise FundingGap("Funding manifest changed while loading backtest inputs")
            return FundingWindowSnapshot(
                symbol=symbol,
                start_ms=start_ms,
                end_ms=end_ms,
                events=records,
                expected_timestamps_ms=times,
                expected_event_fingerprints=fingerprints,
                complete=True,
                source=_window_source(records),
            )
