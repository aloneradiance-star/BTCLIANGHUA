"""Integration test against PostgreSQL NUMERIC; never a trading-account test."""

import asyncio
import os
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import time_ns

import pytest
from sqlalchemy import create_engine, delete, insert, select

from baqs.market_data.funding import FundingStore
from baqs.market_data.funding_history import PublicFundingBackfill
from baqs.market_data.repository import MarketStreamStore
from baqs.market_data.schema import FundingGap, FundingRateRecord
from baqs.models import Candle, FundingCoverageRecord, FundingRate, MarketStreamState


@pytest.mark.skipif(
    not os.environ.get("BAQS_TEST_POSTGRES_URL"),
    reason="PostgreSQL integration URL not provided",
)
def test_postgresql_numeric_precision_and_utc() -> None:
    engine = create_engine(os.environ["BAQS_TEST_POSTGRES_URL"])
    open_time = datetime(2026, 11, 17, 12, 0, tzinfo=UTC)
    price = Decimal("95000.123456789012")
    try:
        with engine.begin() as conn:
            conn.execute(
                insert(Candle).values(
                    symbol="BTCUSDT",
                    timeframe="5m",
                    open_time=open_time,
                    close_time=datetime(2026, 11, 17, 12, 5, tzinfo=UTC),
                    open=price,
                    high=Decimal("95005"),
                    low=Decimal("94990"),
                    close=Decimal("95001"),
                    volume=Decimal("0.012345678901"),
                    is_final=True,
                    source="POSTGRES_CI",
                )
            )
            result = conn.execute(
                select(Candle.open, Candle.open_time).where(
                    Candle.symbol == "BTCUSDT",
                    Candle.timeframe == "5m",
                    Candle.open_time == open_time,
                )
            ).one()
            assert result[0] == price
            assert result[1].utcoffset().total_seconds() == 0
            funding_time = datetime(2026, 11, 17, 16, 0, tzinfo=UTC)
            funding_rate = Decimal("0.000123456789")
            mark_price = Decimal("95000.123456789012")
            conn.execute(
                insert(FundingRate).values(
                    symbol="BTCUSDT",
                    funding_time=funding_time,
                    rate_type="Regular",
                    funding_rate=funding_rate,
                    mark_price=mark_price,
                    source="POSTGRES_CI",
                )
            )
            funding = conn.execute(
                select(FundingRate.funding_rate, FundingRate.mark_price).where(
                    FundingRate.symbol == "BTCUSDT",
                    FundingRate.funding_time == funding_time,
                    FundingRate.rate_type == "Regular",
                )
            ).one()
            assert funding[0] == funding_rate
            assert funding[1] == mark_price
            conn.execute(
                delete(FundingRate).where(
                    FundingRate.symbol == "BTCUSDT",
                    FundingRate.funding_time == funding_time,
                    FundingRate.rate_type == "Regular",
                )
            )
            conn.execute(
                delete(Candle).where(
                    Candle.symbol == "BTCUSDT",
                    Candle.timeframe == "5m",
                    Candle.open_time == open_time,
                )
            )
    finally:
        engine.dispose()


@pytest.mark.skipif(
    not os.environ.get("BAQS_TEST_POSTGRES_URL"),
    reason="PostgreSQL integration URL not provided",
)
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("funding_rate", "-0.0001234567894"),
        ("mark_price", "95000.1234567890124"),
    ],
)
def test_postgresql_rejects_lossy_funding_batch_and_allows_retry(field: str, value: str) -> None:
    engine = create_engine(os.environ["BAQS_TEST_POSTGRES_URL"])
    start = datetime(2026, 11, 18, tzinfo=UTC)
    end = start + timedelta(minutes=3)
    start_ms = int(start.timestamp()) * 1_000
    end_ms = int(end.timestamp()) * 1_000
    first = FundingRateRecord(
        "ETHUSDT",
        start_ms + 60_002,
        Decimal("0.000123456789"),
        Decimal("95000.123456789012"),
        "Regular",
    )
    second = replace(first, funding_time_ms=start_ms + 120_003, rate_type="Special")
    events = [first, replace(second, **{field: Decimal(value)})]
    stored_events = (
        FundingRate.symbol == first.symbol,
        FundingRate.funding_time >= start,
        FundingRate.funding_time < end,
    )

    class Reader:
        async def server_time_ms(self) -> int:
            return end_ms

        async def fetch_funding_range(
            self, symbol: str, start_ms: int, end_ms: int, **limits: int | float
        ) -> list[FundingRateRecord]:
            return events

    try:
        store = FundingStore(engine)
        backfill = PublicFundingBackfill(Reader(), store)
        with pytest.raises(FundingGap, match="could not store funding rate or mark price exactly"):
            asyncio.run(backfill.run(first.symbol, start_ms, end_ms))
        with engine.connect() as conn:
            assert conn.execute(select(FundingRate.funding_time).where(*stored_events)).all() == []
        assert store.coverage_readiness(first.symbol, start_ms, end_ms)["status"] == "NO_COVERAGE"

        events[1] = second
        report = asyncio.run(backfill.run(first.symbol, start_ms, end_ms))
        assert report.created_events == 2
        assert store.load_window(first.symbol, start_ms, end_ms).events == (first, second)
        assert asyncio.run(backfill.run(first.symbol, start_ms, end_ms)).reused_events == 2
    finally:
        with engine.begin() as conn:
            conn.execute(
                delete(FundingCoverageRecord).where(
                    FundingCoverageRecord.symbol == first.symbol,
                    FundingCoverageRecord.start_time == start,
                    FundingCoverageRecord.end_time == end,
                )
            )
            conn.execute(delete(FundingRate).where(*stored_events))
        engine.dispose()


@pytest.mark.skipif(
    not os.environ.get("BAQS_TEST_POSTGRES_URL"),
    reason="PostgreSQL integration URL not provided",
)
def test_postgresql_market_stream_status_is_shared_between_engines() -> None:
    url = os.environ["BAQS_TEST_POSTGRES_URL"]
    writer = create_engine(url)
    reader = create_engine(url)
    try:
        publisher = MarketStreamStore(writer)
        observer = MarketStreamStore(reader)
        received_ms = time_ns() // 1_000_000
        publisher.record_message(received_ms)
        assert observer.health() == {"status": "CONNECTED", "last_message_ms": received_ms}
        publisher.record_message(None)
        assert observer.health() == {"status": "DISCONNECTED", "last_message_ms": None}
    finally:
        with writer.begin() as conn:
            conn.execute(delete(MarketStreamState))
        writer.dispose()
        reader.dispose()
