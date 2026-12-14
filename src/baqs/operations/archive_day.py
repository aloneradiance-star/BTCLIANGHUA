"""Verify one UTC day for delayed PAPER research, without touching the live stack."""

import argparse
import json
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Literal

import httpx
from pydantic import ValidationError

from baqs.market_data.schema import INTERVAL_MS, SYMBOLS
from baqs.market_data.vision_archive import (
    ArchiveAccessRestricted,
    ArchiveError,
    ArchiveKey,
    ArchiveMissing,
    ArchiveReader,
    ArchiveUnavailable,
    LocalArchiveReader,
    VerifiedArchive,
    VisionArchiveReader,
    count_matching_rollups,
    verify_archive,
)
from baqs.settings import get_settings

Source = Literal["LOCAL_VISION_FILES", "BINANCE_VISION"]
FeedStatus = Literal["VERIFIED", "MISSING", "UNAVAILABLE", "INVALID", "NOT_CHECKED"]
DayStatus = Literal["VERIFIED", "INCOMPLETE", "FAILED"]
VerifiedFeeds = dict[tuple[str, str], VerifiedArchive]


@dataclass(frozen=True, slots=True)
class FeedCheck:
    symbol: str
    timeframe: str
    status: FeedStatus
    bars: int = 0
    sha256: str | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class RollupCheck:
    symbol: str
    timeframe: str
    expected: int
    matched: int


@dataclass(frozen=True, slots=True)
class ArchiveDayReport:
    source: Source
    as_of_utc: str
    day_start_utc: str
    day_end_utc: str
    seconds_since_day_close: int
    status: DayStatus
    feeds: tuple[FeedCheck, ...]
    rollups: tuple[RollupCheck, ...]
    run_kind: Literal["DELAYED_ARCHIVE_PAPER_PREFLIGHT"] = "DELAYED_ARCHIVE_PAPER_PREFLIGHT"
    live_market_acceptance: Literal[False] = False
    execution_enabled: Literal[False] = False


def audit_archive_day(
    reader: ArchiveReader, day: date, as_of: datetime, source: Source
) -> ArchiveDayReport:
    report, _ = load_archive_day(reader, day, as_of, source)
    return report


def load_archive_day(
    reader: ArchiveReader, day: date, as_of: datetime, source: Source
) -> tuple[ArchiveDayReport, VerifiedFeeds | None]:
    """Keep the same verified bytes for offline consumers; release no partial day."""
    if as_of.utcoffset() is None:
        raise ValueError("Audit time must be timezone-aware")
    as_of = as_of.astimezone(UTC)
    if day >= as_of.date():
        raise ValueError("Archive day must have already closed in UTC")
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    end = start + timedelta(days=1)
    feeds: list[FeedCheck] = []
    valid: VerifiedFeeds = {}
    restricted = False
    for symbol in sorted(SYMBOLS):
        for timeframe in INTERVAL_MS:
            if restricted:
                feeds.append(FeedCheck(symbol, timeframe, "NOT_CHECKED", reason="Access refused"))
                continue
            try:
                archive = verify_archive(reader, ArchiveKey(symbol, timeframe, day))
            except ArchiveAccessRestricted as exc:
                restricted = True
                feeds.append(FeedCheck(symbol, timeframe, "UNAVAILABLE", reason=str(exc)))
            except ArchiveMissing as exc:
                feeds.append(FeedCheck(symbol, timeframe, "MISSING", reason=str(exc)))
            except ArchiveUnavailable as exc:
                feeds.append(FeedCheck(symbol, timeframe, "UNAVAILABLE", reason=str(exc)))
            except ArchiveError as exc:
                feeds.append(FeedCheck(symbol, timeframe, "INVALID", reason=str(exc)))
            else:
                valid[symbol, timeframe] = archive
                feeds.append(
                    FeedCheck(symbol, timeframe, "VERIFIED", len(archive.bars), archive.digest)
                )

    rollups: list[RollupCheck] = []
    for symbol in sorted(SYMBOLS):
        minutes = valid.get((symbol, "1m"))
        if minutes is None:
            continue
        for timeframe in ("5m", "15m", "1h"):
            reference = valid.get((symbol, timeframe))
            if reference is not None:
                matched = count_matching_rollups(minutes.bars, reference.bars, timeframe)
                rollups.append(RollupCheck(symbol, timeframe, len(reference.bars), matched))

    status: DayStatus = "VERIFIED"
    if any(feed.status in {"INVALID", "UNAVAILABLE"} for feed in feeds) or any(
        rollup.matched != rollup.expected for rollup in rollups
    ):
        status = "FAILED"
    elif any(feed.status != "VERIFIED" for feed in feeds):
        status = "INCOMPLETE"

    report = ArchiveDayReport(
        source,
        as_of.isoformat(),
        start.isoformat(),
        end.isoformat(),
        int((as_of - end).total_seconds()),
        status,
        tuple(feeds),
        tuple(rollups),
    )
    return report, valid if status == "VERIFIED" else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True, type=date.fromisoformat, help="A closed UTC date")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--archive-dir", type=Path, help="Local folder with eight ZIP/sidecar pairs"
    )
    source.add_argument(
        "--fetch", action="store_true", help="Opt into Binance Vision archive HTTPS"
    )
    args = parser.parse_args(argv)
    try:
        get_settings()
    except ValidationError:
        parser.error("Archive research requires valid PAPER settings with live execution disabled")
    as_of = datetime.now(UTC)
    if args.day >= as_of.date():
        parser.error("Archive day must have already closed in UTC")
    if args.fetch:
        with httpx.Client(
            timeout=10,
            trust_env=False,
            follow_redirects=False,
            headers={"Accept-Encoding": "identity"},
        ) as client:
            report = audit_archive_day(
                VisionArchiveReader(client), args.day, as_of, "BINANCE_VISION"
            )
    else:
        report = audit_archive_day(
            LocalArchiveReader(args.archive_dir), args.day, as_of, "LOCAL_VISION_FILES"
        )
    print(json.dumps(asdict(report), sort_keys=True))
    return {"VERIFIED": 0, "INCOMPLETE": 3, "FAILED": 1}[report.status]


if __name__ == "__main__":
    raise SystemExit(main())
