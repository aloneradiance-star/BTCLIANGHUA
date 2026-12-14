"""Classify a verified archive day using only closed candles on the replay clock."""

import argparse
import json
from collections import deque
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Literal

from pydantic import ValidationError

from baqs.indicators.engine import FeatureRow, compute_features
from baqs.market_data.schema import INTERVAL_MS, SYMBOLS, FinalCandle
from baqs.market_data.vision_archive import (
    DAY_MS,
    ArchiveError,
    ArchiveKey,
    ArchiveMissing,
    ArchiveReader,
    LocalArchiveReader,
    verify_archive,
)
from baqs.operations.archive_day import ArchiveDayReport, load_archive_day
from baqs.operations.archive_replay import ReplayTick, iter_replay_ticks
from baqs.regime.gate import GateState, advance
from baqs.regime.rules import REGIME_VERSION, REGIMES, RegimeUnavailable, classify_candidate
from baqs.regime.service import REQUIRED
from baqs.settings import get_settings

History = dict[tuple[str, str], deque[FinalCandle]]


def required_warmup_archives(day: date) -> Iterator[ArchiveKey]:
    for symbol in sorted(SYMBOLS):
        for timeframe, count in REQUIRED.items():
            span = count * INTERVAL_MS[timeframe]
            days = (span + DAY_MS - 1) // DAY_MS
            for offset in range(days, 0, -1):
                yield ArchiveKey(symbol, timeframe, day - timedelta(days=offset))


@dataclass(frozen=True, slots=True)
class RegimeObservation:
    symbol: str
    close_ms: int
    candidate: str
    source_15m_close_ms: int
    source_1h_close_ms: int
    metrics: dict[str, str | None]
    reasons: tuple[str, ...]
    gate_state: GateState


def iter_regime_observations(
    ticks: Iterable[ReplayTick], warmup: History
) -> Iterator[RegimeObservation]:
    """Apply the same history sizes, classifier and gate as the PAPER service."""
    windows = {key: deque(bars, maxlen=REQUIRED[key[1]]) for key, bars in warmup.items()}
    features: dict[tuple[str, str], list[FeatureRow]] = {}
    states = {symbol: GateState() for symbol in SYMBOLS}
    for tick in ticks:
        for archived in tick.bars:
            candle = archived.candle
            if candle.close_ms > tick.as_of_ms:
                raise RegimeUnavailable("FUTURE_REPLAY_CANDLE")
            if candle.timeframe in REQUIRED:
                windows[candle.symbol, candle.timeframe].append(candle)

        for symbol in sorted(SYMBOLS):
            for timeframe, count in REQUIRED.items():
                step = INTERVAL_MS[timeframe]
                cutoff = tick.as_of_ms // step * step
                window = windows.get((symbol, timeframe))
                if window is None or len(window) != count or window[-1].close_ms != cutoff:
                    raise RegimeUnavailable(f"{symbol}_{timeframe}_REPLAY_HISTORY_INCOMPLETE")

            for timeframe in ("15m", "1h"):
                key = (symbol, timeframe)
                window = windows[key]
                if key not in features or features[key][-1].close_ms != window[-1].close_ms:
                    features[key] = compute_features(tuple(window))

            features15 = features[symbol, "15m"]
            features1h = features[symbol, "1h"]
            candidate = classify_candidate(tuple(windows[symbol, "15m"]), features15, features1h)
            transition = advance(states[symbol], candidate.regime, tick.as_of_ms)
            states[symbol] = transition.state
            yield RegimeObservation(
                symbol,
                tick.as_of_ms,
                candidate.regime,
                features15[-1].close_ms,
                features1h[-1].close_ms,
                candidate.metrics,
                (*candidate.reasons, *transition.reasons),
                transition.state,
            )


@dataclass(frozen=True, slots=True)
class ArchiveRegimeReport:
    status: Literal["REPLAYED", "INCOMPLETE", "FAILED"]
    preflight: ArchiveDayReport
    warmup_sha256_by_file: dict[str, str]
    reason: str | None = None
    observations: int = 0
    regimes_by_symbol: dict[str, dict[str, int]] | None = None
    observations_sha256: str | None = None
    classifier_version: str = REGIME_VERSION
    run_kind: Literal["DELAYED_ARCHIVE_REGIME_REPLAY"] = "DELAYED_ARCHIVE_REGIME_REPLAY"
    live_market_acceptance: Literal[False] = False
    execution_enabled: Literal[False] = False


def replay_archive_regimes(
    reader: ArchiveReader, warmup_reader: ArchiveReader, day: date, as_of: datetime
) -> ArchiveRegimeReport:
    preflight, feeds = load_archive_day(reader, day, as_of, "LOCAL_VISION_FILES")
    if feeds is None:
        status: Literal["INCOMPLETE", "FAILED"] = (
            "INCOMPLETE" if preflight.status == "INCOMPLETE" else "FAILED"
        )
        return ArchiveRegimeReport(status, preflight, {}, "Target day did not verify")

    manifest: dict[str, str] = {}
    warmup: History = {
        (symbol, timeframe): deque(maxlen=count)
        for symbol in SYMBOLS
        for timeframe, count in REQUIRED.items()
    }
    for key in required_warmup_archives(day):
        try:
            verified = verify_archive(warmup_reader, key)
        except ArchiveMissing as exc:
            return ArchiveRegimeReport("INCOMPLETE", preflight, manifest, f"{key.filename}: {exc}")
        except ArchiveError as exc:
            return ArchiveRegimeReport("FAILED", preflight, manifest, f"{key.filename}: {exc}")
        warmup[key.symbol, key.timeframe].extend(bar.candle for bar in verified.bars)
        manifest[key.filename] = verified.digest

    counts = {symbol: dict.fromkeys(sorted(REGIMES), 0) for symbol in sorted(SYMBOLS)}
    observations = 0
    digest = sha256()
    try:
        for item in iter_regime_observations(iter_replay_ticks(day, feeds), warmup):
            counts[item.symbol][item.gate_state.current] += 1
            digest.update((json.dumps(asdict(item), sort_keys=True) + "\n").encode("utf-8"))
            observations += 1
    except (RegimeUnavailable, ValueError) as exc:
        return ArchiveRegimeReport("FAILED", preflight, manifest, str(exc))
    if any(
        sum(per_symbol.values()) != DAY_MS // INTERVAL_MS["5m"] for per_symbol in counts.values()
    ):
        return ArchiveRegimeReport("FAILED", preflight, manifest, "Incomplete observation coverage")
    return ArchiveRegimeReport(
        "REPLAYED",
        preflight,
        manifest,
        observations=observations,
        regimes_by_symbol=counts,
        observations_sha256=digest.hexdigest(),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True, type=date.fromisoformat, help="A closed UTC date")
    parser.add_argument("--archive-dir", required=True, type=Path)
    parser.add_argument("--warmup-dir", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        get_settings()
    except ValidationError:
        parser.error("Archive regime replay requires PAPER settings with live execution disabled")
    as_of = datetime.now(UTC)
    if args.day >= as_of.date():
        parser.error("Archive day must have already closed in UTC")
    try:
        report = replay_archive_regimes(
            LocalArchiveReader(args.archive_dir),
            LocalArchiveReader(args.warmup_dir),
            args.day,
            as_of,
        )
    except OverflowError:
        parser.error("Archive date is too early for the required warm-up")
    print(json.dumps(asdict(report), sort_keys=True))
    return {"REPLAYED": 0, "INCOMPLETE": 3, "FAILED": 1}[report.status]


if __name__ == "__main__":
    raise SystemExit(main())
