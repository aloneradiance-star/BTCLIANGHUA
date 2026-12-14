"""Replay verified Binance Vision candles on an offline, historical 5m clock."""

import argparse
import json
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, time
from hashlib import sha256
from pathlib import Path
from typing import Literal

from pydantic import ValidationError

from baqs.market_data.schema import INTERVAL_MS, SYMBOLS
from baqs.market_data.vision_archive import (
    DAY_MS,
    ArchivedKline,
    ArchiveReader,
    LocalArchiveReader,
)
from baqs.operations.archive_day import ArchiveDayReport, VerifiedFeeds, load_archive_day
from baqs.settings import get_settings

_STEP_MS = INTERVAL_MS["5m"]


@dataclass(frozen=True, slots=True)
class ReplayTick:
    """Candles that closed during one historical 5m interval."""

    as_of_ms: int
    bars: tuple[ArchivedKline, ...]


def iter_replay_ticks(day: date, feeds: VerifiedFeeds) -> Iterator[ReplayTick]:
    """Consume only a complete verified day from load_archive_day."""
    start_ms = int(datetime.combine(day, time.min, UTC).timestamp()) * 1000
    series = [
        (interval, feeds[symbol, timeframe].bars)
        for symbol in sorted(SYMBOLS)
        for timeframe, interval in INTERVAL_MS.items()
    ]
    for elapsed in range(_STEP_MS, DAY_MS + 1, _STEP_MS):
        released = [
            bar
            for interval, bars in series
            for bar in bars[(elapsed - _STEP_MS) // interval : elapsed // interval]
        ]
        released.sort(key=lambda bar: bar.candle.close_ms)
        yield ReplayTick(start_ms + elapsed, tuple(released))


@dataclass(frozen=True, slots=True)
class ArchiveReplayReport:
    status: Literal["REPLAYED", "INCOMPLETE", "FAILED"]
    preflight: ArchiveDayReport
    expected_ticks: int
    replayed_ticks: int
    released_bars_by_interval: dict[str, int]
    first_tick_utc: str | None
    last_tick_utc: str | None
    replay_sha256: str | None
    run_kind: Literal["DELAYED_ARCHIVE_PAPER_REPLAY"] = "DELAYED_ARCHIVE_PAPER_REPLAY"
    live_market_acceptance: Literal[False] = False
    execution_enabled: Literal[False] = False


def replay_archive_day(reader: ArchiveReader, day: date, as_of: datetime) -> ArchiveReplayReport:
    """Report a reproducible sequence digest without exporting raw candle rows."""
    preflight, feeds = load_archive_day(reader, day, as_of, "LOCAL_VISION_FILES")
    counts = dict.fromkeys(INTERVAL_MS, 0)
    expected = DAY_MS // _STEP_MS
    if feeds is None:
        status: Literal["INCOMPLETE", "FAILED"] = (
            "INCOMPLETE" if preflight.status == "INCOMPLETE" else "FAILED"
        )
        return ArchiveReplayReport(status, preflight, expected, 0, counts, None, None, None)

    digest = sha256()
    first_tick = last_tick = None
    replayed = 0
    for tick in iter_replay_ticks(day, feeds):
        last_tick = datetime.fromtimestamp(tick.as_of_ms // 1000, UTC).isoformat()
        if first_tick is None:
            first_tick = last_tick
        digest.update(f"{tick.as_of_ms}\n".encode("ascii"))
        for bar in tick.bars:
            candle = bar.candle
            counts[candle.timeframe] += 1
            row = (candle.symbol, candle.timeframe, candle.open_ms, *bar.fingerprint())
            digest.update((",".join(map(str, row)) + "\n").encode("ascii"))
        replayed += 1
    return ArchiveReplayReport(
        "REPLAYED", preflight, expected, replayed, counts, first_tick, last_tick, digest.hexdigest()
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True, type=date.fromisoformat, help="A closed UTC date")
    parser.add_argument(
        "--archive-dir", required=True, type=Path, help="Local ZIP/sidecar directory"
    )
    args = parser.parse_args(argv)
    try:
        get_settings()
    except ValidationError:
        parser.error("Archive replay requires valid PAPER settings with live execution disabled")
    as_of = datetime.now(UTC)
    if args.day >= as_of.date():
        parser.error("Archive day must have already closed in UTC")

    report = replay_archive_day(LocalArchiveReader(args.archive_dir), args.day, as_of)
    print(json.dumps(asdict(report), sort_keys=True))
    return {"REPLAYED": 0, "INCOMPLETE": 3, "FAILED": 1}[report.status]


if __name__ == "__main__":
    raise SystemExit(main())
