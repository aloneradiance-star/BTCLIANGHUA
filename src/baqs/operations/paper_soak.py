"""Bounded, manually invoked read-only PAPER observation and coverage report."""

import argparse
import json
from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from time import monotonic, sleep, time_ns
from typing import cast

import httpx
from sqlalchemy import Engine, create_engine, make_url
from sqlalchemy.exc import SQLAlchemyError

from baqs.market_data.repository import STREAM_IDLE_TIMEOUT_SECONDS
from baqs.market_data.schema import INTERVAL_MS, SYMBOLS
from baqs.operations.coverage import audit_coverage
from baqs.operations.soak_binding import BINDING_PATH, RunBinding, binding_session
from baqs.regime.gate import FIVE_MIN_MS, GateState
from baqs.regime.rules import REGIME_VERSION, REGIMES
from baqs.settings import get_settings

MAX_DURATION_SECONDS = 7 * 86_400
REQUEST_TIMEOUT_SECONDS = 5.0
FEEDS = tuple(f"{symbol}/{tf}" for symbol in sorted(SYMBOLS) for tf in INTERVAL_MS)


@dataclass(frozen=True)
class Probe:
    state: str
    http_status: int | None = None
    payload: dict[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class FeedObservation:
    status: str
    latest_open_ms: int | None = None
    gap_count: int | None = None


@dataclass(frozen=True)
class RegimeObservation:
    status: str
    close_ms: int | None = None
    regime: str | None = None


@dataclass(frozen=True)
class Observation:
    slot: int
    elapsed_ms: int
    observed_at_ms: int
    probe_duration_ms: int
    http_status: dict[str, int | None]
    health_status: str
    collector_status: str
    collector_last_message_ms: int | None
    feeds: dict[str, FeedObservation]
    regimes: dict[str, RegimeObservation]
    market_ready: bool
    fully_ready: bool
    unsafe_response: bool
    database_binding_status: str = "NOT_CHECKED"


def _object(value: object) -> dict[str, object]:
    return cast(dict[str, object], value) if isinstance(value, dict) else {}


def _stamp(value: object, *, whole_second: bool = False) -> int | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is not None and (not whole_second or parsed.microsecond == 0):
            return _natural(int(parsed.timestamp() * 1000))
    except (ValueError, OverflowError, OSError):
        pass
    return None


def _natural(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _probe(client: httpx.Client, path: str) -> Probe:
    try:
        response = client.get(path)
    except httpx.HTTPError:
        return Probe("TRANSPORT_ERROR")
    try:
        payload = _object(response.json())
    except ValueError:
        return Probe("INVALID_RESPONSE", response.status_code)
    if payload.get("execution_enabled") is True:
        return Probe("UNSAFE_RESPONSE", response.status_code)
    if response.status_code not in (200, 503):
        return Probe(f"HTTP_{response.status_code}", response.status_code, payload)
    if payload.get("execution_enabled") is not False:
        return Probe("INVALID_RESPONSE", response.status_code, payload)
    return Probe("OK", response.status_code, payload)


def _unavailable(probe: Probe) -> str:
    if probe.state != "OK":
        return probe.state
    if probe.http_status == 503 and probe.payload.get("reason") == "DATABASE_UNAVAILABLE":
        return "DATABASE_UNAVAILABLE"
    return "INVALID_RESPONSE"


def _health(probe: Probe) -> str:
    if probe.state != "OK":
        return probe.state
    payload = probe.payload
    if (
        probe.http_status == 200
        and payload.get("status") == "DATA_READY"
        and payload.get("database") == "CONNECTED"
        and payload.get("market_data") == "READY"
    ):
        return "DATA_READY"
    if (
        probe.http_status == 503
        and payload.get("status") == "DEGRADED"
        and payload.get("market_data") == "UNAVAILABLE"
    ):
        if payload.get("database") == "UNAVAILABLE":
            return "DATABASE_UNAVAILABLE"
        if payload.get("database") == "CONNECTED":
            return "DEGRADED"
    return "INVALID_RESPONSE"


def _feed(value: object, observed_at_ms: int, step: int) -> FeedObservation:
    item = _object(value)
    status = item.get("status")
    latest = _natural(item.get("latest_open_ms"))
    gaps = _natural(item.get("gap_count"))
    if status == "NO_DATA" and item.get("latest_open_ms") is None and item.get("gap_count") is None:
        return FeedObservation("NO_DATA")
    if (
        status in ("READY", "GAP", "STALE")
        and isinstance(status, str)
        and latest is not None
        and gaps is not None
        and latest % step == 0
    ):
        if status == "READY" and (
            gaps != 0 or not 0 <= observed_at_ms - (latest + step) <= 2 * step
        ):
            return FeedObservation("INVALID_RESPONSE")
        return FeedObservation(status, latest, gaps)
    return FeedObservation("INVALID_RESPONSE")


def _market(
    probe: Probe, started_ms: int, finished_ms: int
) -> tuple[str, int | None, dict[str, FeedObservation]]:
    observed = _stamp(probe.payload.get("observed_at"))
    if (
        probe.state != "OK"
        or probe.http_status != 200
        or observed is None
        or not started_ms <= observed <= finished_ms
    ):
        status = _unavailable(probe)
        return status, None, {key: FeedObservation(status) for key in FEEDS}
    collector = _object(probe.payload.get("collector"))
    state = collector.get("status")
    receipt = _natural(collector.get("last_message_ms"))
    if state in ("CONNECTED", "STALE") and receipt is not None and isinstance(state, str):
        collector_status = state
        if state == "CONNECTED" and (
            receipt > finished_ms or observed - receipt >= STREAM_IDLE_TIMEOUT_SECONDS * 1000
        ):
            collector_status = "INVALID_RESPONSE"
    elif state in ("DISCONNECTED", "NOT_STARTED") and collector.get("last_message_ms") is None:
        collector_status = str(state)
    else:
        collector_status = "INVALID_RESPONSE"
    feeds = _object(probe.payload.get("feeds"))
    return (
        collector_status,
        receipt,
        {
            f"{symbol}/{timeframe}": _feed(
                _object(feeds.get(symbol)).get(timeframe), observed, step
            )
            for symbol in sorted(SYMBOLS)
            for timeframe, step in INTERVAL_MS.items()
        },
    )


def _regime(item: dict[str, object], symbol: str, observed: int) -> RegimeObservation:
    if item.get("symbol") != symbol or item.get("timeframe") != "5m":
        return RegimeObservation("INVALID_RESPONSE")
    if item.get("status") == "UNAVAILABLE":
        return RegimeObservation("UNAVAILABLE")
    close = _stamp(item.get("candle_close_time"), whole_second=True)
    regime = item.get("regime")
    features = _object(item.get("features"))
    if (
        item.get("status") != "READY"
        or item.get("classifier_version") != REGIME_VERSION
        or not isinstance(regime, str)
        or regime not in REGIMES
        or close is None
        or close != observed // FIVE_MIN_MS * FIVE_MIN_MS
        or item.get("execution_enabled") is not False
        or features.get("signal_allowed") is not False
        or features.get("probability_calibrated") is not False
        or features.get("source_15m_close_ms") != close // INTERVAL_MS["15m"] * INTERVAL_MS["15m"]
        or features.get("source_1h_close_ms") != close // INTERVAL_MS["1h"] * INTERVAL_MS["1h"]
    ):
        return RegimeObservation("INVALID_RESPONSE")
    try:
        gate = GateState.from_dict(features.get("gate_state"))
    except ValueError:
        return RegimeObservation("INVALID_RESPONSE")
    if gate.current != regime or gate.last_processed_ms != close:
        return RegimeObservation("INVALID_RESPONSE")
    return RegimeObservation("READY", close, regime)


def _regimes(
    probe: Probe, started_ms: int, finished_ms: int
) -> tuple[dict[str, RegimeObservation], bool]:
    observed = _stamp(probe.payload.get("observed_at"))
    items = _object(probe.payload.get("symbols"))
    unsafe_symbols = {
        symbol
        for symbol in SYMBOLS
        if _object(items.get(symbol)).get("execution_enabled") is True
        or _object(_object(items.get(symbol)).get("features")).get("signal_allowed") is True
    }
    if (
        probe.state != "OK"
        or probe.http_status != 200
        or observed is None
        or not started_ms <= observed <= finished_ms
        or probe.payload.get("timeframe") != "5m"
    ):
        status = _unavailable(probe)
        return {symbol: RegimeObservation(status) for symbol in sorted(SYMBOLS)}, bool(
            unsafe_symbols
        )
    return {
        symbol: (
            RegimeObservation("UNSAFE_RESPONSE")
            if symbol in unsafe_symbols
            else _regime(_object(items.get(symbol)), symbol, observed)
        )
        for symbol in sorted(SYMBOLS)
    }, bool(unsafe_symbols)


def observe(client: httpx.Client, slot: int, elapsed_ms: int) -> Observation:
    started = monotonic()
    wall = time_ns() // 1_000_000
    health = _probe(client, "/api/v1/health")
    market = (
        Probe("NOT_OBSERVED")
        if health.state == "UNSAFE_RESPONSE"
        else _probe(client, "/api/v1/market/health")
    )
    regimes = (
        Probe("NOT_OBSERVED")
        if "UNSAFE_RESPONSE" in (health.state, market.state)
        else _probe(client, "/api/v1/market/regimes?timeframe=5m")
    )
    finished_ms = time_ns() // 1_000_000
    health_status = _health(health)
    collector_status, receipt, feeds = _market(market, wall, finished_ms)
    observations, unsafe_nested = _regimes(regimes, wall, finished_ms)
    unsafe = unsafe_nested or any(
        probe.state == "UNSAFE_RESPONSE" for probe in (health, market, regimes)
    )
    ready = (
        not unsafe
        and health_status == "DATA_READY"
        and collector_status == "CONNECTED"
        and all(feed.status == "READY" for feed in feeds.values())
    )
    return Observation(
        slot=slot,
        elapsed_ms=elapsed_ms,
        observed_at_ms=wall,
        probe_duration_ms=round((monotonic() - started) * 1000),
        http_status={
            "health": health.http_status,
            "market_health": market.http_status,
            "regimes": regimes.http_status,
        },
        health_status=health_status,
        collector_status=collector_status,
        collector_last_message_ms=receipt,
        feeds=feeds,
        regimes=observations,
        market_ready=ready,
        fully_ready=ready and all(item.status == "READY" for item in observations.values()),
        unsafe_response=unsafe,
    )


def _fraction(numerator: int, denominator: int) -> str | None:
    return format(Decimal(numerator) / Decimal(denominator), ".6f") if denominator else None


@dataclass
class Availability:
    count: int = 0
    ready: int = 0
    unavailable_since_ms: int | None = None
    last_observed_ms: int = 0
    recoveries: list[dict[str, int]] = field(default_factory=list)

    def add(self, ready: bool, elapsed_ms: int) -> None:
        self.count += 1
        self.last_observed_ms = elapsed_ms
        if ready:
            self.ready += 1
            if self.unavailable_since_ms is not None:
                self.recoveries.append(
                    {
                        "first_unavailable_elapsed_ms": self.unavailable_since_ms,
                        "first_recovered_elapsed_ms": elapsed_ms,
                        "observed_recovery_interval_ms": elapsed_ms - self.unavailable_since_ms,
                    }
                )
                self.unavailable_since_ms = None
        elif self.unavailable_since_ms is None:
            self.unavailable_since_ms = elapsed_ms

    def report(self) -> dict[str, object]:
        unresolved = None
        if self.unavailable_since_ms is not None:
            unresolved = {
                "first_unavailable_elapsed_ms": self.unavailable_since_ms,
                "last_observed_elapsed_ms": self.last_observed_ms,
                "observed_unavailable_interval_ms": self.last_observed_ms
                - self.unavailable_since_ms,
            }
        return {
            "ready_samples": self.ready,
            "observed_samples": self.count,
            "observed_ready_fraction": _fraction(self.ready, self.count),
            "recoveries": self.recoveries,
            "unresolved_incident": unresolved,
        }


class Statistics:
    def __init__(self) -> None:
        self.market = Availability()
        self.full = Availability()
        self.health: Counter[str] = Counter()
        self.collector: Counter[str] = Counter()
        self.feeds: dict[str, Counter[str]] = {key: Counter() for key in FEEDS}
        self.regimes: dict[str, Counter[str]] = {symbol: Counter() for symbol in sorted(SYMBOLS)}
        self.ready_closes: dict[str, set[int]] = {symbol: set() for symbol in sorted(SYMBOLS)}

    def add(self, sample: Observation) -> None:
        self.market.add(sample.market_ready, sample.elapsed_ms)
        self.full.add(sample.fully_ready, sample.elapsed_ms)
        self.health[sample.health_status] += 1
        self.collector[sample.collector_status] += 1
        for key, feed in sample.feeds.items():
            self.feeds[key][feed.status] += 1
        for symbol, observation in sample.regimes.items():
            self.regimes[symbol][observation.status] += 1
            if observation.status == "READY" and observation.close_ms is not None:
                self.ready_closes[symbol].add(observation.close_ms)

    def report(self) -> dict[str, object]:
        return {
            "market": self.market.report(),
            "market_and_classification": self.full.report(),
            "health_status_counts": dict(self.health),
            "collector_status_counts": dict(self.collector),
            "feed_status_counts": {key: dict(counts) for key, counts in self.feeds.items()},
            "regime_status_counts": {key: dict(counts) for key, counts in self.regimes.items()},
            "feed_ready_fractions": {
                key: _fraction(counts["READY"], self.market.count)
                for key, counts in self.feeds.items()
            },
            "regime_ready_fractions": {
                key: _fraction(counts["READY"], self.market.count)
                for key, counts in self.regimes.items()
            },
            "distinct_ready_5m_closes": {
                key: len(value) for key, value in self.ready_closes.items()
            },
        }


def _validate_duration(duration_seconds: int, poll_seconds: int) -> None:
    if not 1 <= duration_seconds <= MAX_DURATION_SECONDS or not 5 <= poll_seconds <= 300:
        raise ValueError("Duration must be 1..604800 seconds; poll interval must be 5..300 seconds")


def check_binding(client: httpx.Client, binding: RunBinding | None) -> str:
    if binding is None:
        return "LOCK_UNAVAILABLE"
    if not binding.held():
        return "LOCK_LOST"
    probe = _probe(client, f"{BINDING_PATH}?challenge={binding.key}")
    if probe.state == "UNSAFE_RESPONSE":
        return "UNSAFE_RESPONSE"
    if probe.state != "OK" or probe.http_status != 200 or probe.payload.get("status") != "MATCHED":
        return "API_BINDING_UNVERIFIED"
    return "MATCHED" if binding.held() else "LOCK_LOST"


def capture(
    client: httpx.Client,
    engine: Engine,
    *,
    duration_seconds: int,
    poll_seconds: int,
    output_dir: Path,
) -> dict[str, object]:
    _validate_duration(duration_seconds, poll_seconds)
    output_dir.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        interrupted = False
        try:
            binding = stack.enter_context(binding_session(engine))
        except (SQLAlchemyError, OSError):
            binding = None
        except KeyboardInterrupt:
            binding = None
            interrupted = True
        return _capture_bound(
            client,
            engine,
            binding,
            duration_seconds=duration_seconds,
            poll_seconds=poll_seconds,
            output_dir=output_dir,
            interrupted_before_start=interrupted,
        )


def _capture_bound(
    client: httpx.Client,
    engine: Engine,
    binding: RunBinding | None,
    *,
    duration_seconds: int,
    poll_seconds: int,
    output_dir: Path,
    interrupted_before_start: bool = False,
) -> dict[str, object]:
    planned = (duration_seconds + poll_seconds - 1) // poll_seconds
    stats = Statistics()
    start_ms = time_ns() // 1_000_000
    origin = monotonic()
    deadline = origin + duration_seconds
    status = "INTERRUPTED" if interrupted_before_start else "COMPLETE"
    clock_discontinuous = False
    preflight = "NOT_CHECKED"
    binding_status = "NOT_CHECKED"
    bound_samples = 0
    slot = 0
    with (output_dir / "samples.jsonl").open("x", encoding="utf-8") as stream:
        try:
            if not interrupted_before_start:
                preflight = binding_status = check_binding(client, binding)
                if preflight != "MATCHED":
                    status = (
                        "UNSAFE_RESPONSE"
                        if preflight == "UNSAFE_RESPONSE"
                        else "BINDING_UNVERIFIED"
                    )
            while status == "COMPLETE" and slot < planned:
                target = origin + slot * poll_seconds
                sleep(max(0, target - monotonic()))
                binding_status = check_binding(client, binding)
                if binding_status != "MATCHED":
                    status = (
                        "UNSAFE_RESPONSE"
                        if binding_status == "UNSAFE_RESPONSE"
                        else "BINDING_UNVERIFIED"
                    )
                    break
                now = monotonic()
                if now >= deadline:
                    break
                slot = max(slot, int((now - origin) // poll_seconds))
                sample = observe(client, slot, round((now - origin) * 1000))
                if sample.unsafe_response:
                    binding_status = "NOT_CHECKED_AFTER_UNSAFE"
                else:
                    binding_status = check_binding(client, binding)
                sample = replace(
                    sample,
                    database_binding_status=binding_status,
                    market_ready=sample.market_ready and binding_status == "MATCHED",
                    fully_ready=sample.fully_ready and binding_status == "MATCHED",
                    unsafe_response=sample.unsafe_response or binding_status == "UNSAFE_RESPONSE",
                )
                bound_samples += binding_status == "MATCHED"
                stream.write(json.dumps(asdict(sample), sort_keys=True) + "\n")
                stream.flush()
                stats.add(sample)
                clock_discontinuous |= (
                    abs(sample.observed_at_ms - start_ms - sample.elapsed_ms) > 1000
                )
                if sample.unsafe_response:
                    status = "UNSAFE_RESPONSE"
                    break
                if binding_status != "MATCHED":
                    status = "BINDING_UNVERIFIED"
                    break
                slot += 1
            if status == "COMPLETE":
                sleep(max(0, deadline - monotonic()))
        except KeyboardInterrupt:
            status = "INTERRUPTED"

    end_ms = time_ns() // 1_000_000
    elapsed_ms = round((monotonic() - origin) * 1000)
    audit_end_ms = min(end_ms, start_ms + duration_seconds * 1000)
    clock_difference_ms = end_ms - start_ms - elapsed_ms
    audit: dict[str, object]
    if interrupted_before_start:
        audit = {"status": "UNAVAILABLE", "reason": "BINDING_INTERRUPTED"}
    elif status == "UNSAFE_RESPONSE":
        audit = {"status": "UNAVAILABLE", "reason": "UNSAFE_API_RESPONSE"}
    elif status == "BINDING_UNVERIFIED":
        audit = {"status": "UNAVAILABLE", "reason": "DATABASE_BINDING_UNVERIFIED"}
    elif clock_discontinuous or abs(clock_difference_ms) > 1000:
        audit = {"status": "UNAVAILABLE", "reason": "CLOCK_DISCONTINUITY"}
    else:
        try:
            binding_status = check_binding(client, binding)
            if binding_status == "MATCHED" and binding is not None:
                audit = audit_coverage(engine, start_ms, audit_end_ms, binding_key=binding.key)
                binding_status = check_binding(client, binding)
                if binding_status != "MATCHED" or (
                    audit.get("status") != "UNAVAILABLE"
                    and audit.get("database_binding_status") != "MATCHED"
                ):
                    audit = {"status": "UNAVAILABLE", "reason": "DATABASE_BINDING_UNVERIFIED"}
            else:
                audit = {"status": "UNAVAILABLE", "reason": "DATABASE_BINDING_UNVERIFIED"}
            if binding_status == "UNSAFE_RESPONSE":
                status = "UNSAFE_RESPONSE"
                audit = {"status": "UNAVAILABLE", "reason": "UNSAFE_API_RESPONSE"}
            elif audit.get("reason") == "DATABASE_BINDING_UNVERIFIED" and status != "INTERRUPTED":
                status = "BINDING_UNVERIFIED"
        except KeyboardInterrupt:
            status = "INTERRUPTED"
            audit = {"status": "UNAVAILABLE", "reason": "AUDIT_INTERRUPTED"}

    seen = stats.market.count
    verification_status = "READY"
    if status in {"UNSAFE_RESPONSE", "BINDING_UNVERIFIED"}:
        verification_status = "UNAVAILABLE"
    elif status == "INTERRUPTED":
        verification_status = "INCOMPLETE"
    elif audit["status"] == "UNAVAILABLE":
        verification_status = "UNAVAILABLE"
    elif seen != planned or audit["status"] == "INSUFFICIENT_INTERVAL":
        verification_status = "INCOMPLETE"
    elif stats.full.ready != seen or audit["status"] != "READY":
        verification_status = "DEGRADED"
    summary = {
        "capture_status": status,
        "verification_status": verification_status,
        "execution_enabled": False,
        "started_at_utc": datetime.fromtimestamp(start_ms / 1000, UTC).isoformat(),
        "start_ms": start_ms,
        "end_ms": end_ms,
        "capture_elapsed_ms": elapsed_ms,
        "wall_minus_monotonic_ms": clock_difference_ms,
        "clock_discontinuity_detected": clock_discontinuous or abs(clock_difference_ms) > 1000,
        "audit_window_ms": [start_ms, audit_end_ms],
        "duration_seconds": duration_seconds,
        "poll_seconds": poll_seconds,
        "planned_samples": planned,
        "captured_samples": seen,
        "missed_samples": planned - seen,
        "sample_coverage_fraction": _fraction(seen, planned),
        "database_binding": {
            "method": "POSTGRESQL_SESSION_ADVISORY_CHALLENGE",
            "preflight_status": preflight,
            "last_status": binding_status,
            "matched_observations": bound_samples,
        },
        "observations": stats.report(),
        "database_audit": audit,
    }
    temporary = output_dir / "summary.json.tmp"
    temporary.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(output_dir / "summary.json")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Measure local read-only PAPER service availability"
    )
    parser.add_argument("--api-port", type=int, default=8000)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--poll-seconds", type=int, default=15)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    _validate_duration(args.duration_seconds, args.poll_seconds)
    if not 1 <= args.api_port <= 65535:
        parser.error("API port must be 1..65535")
    settings = get_settings()
    if settings.environment != "PAPER" or settings.live_enabled:
        raise RuntimeError("Soak measurement requires PAPER")
    if make_url(settings.database_url).get_backend_name() != "postgresql":
        raise RuntimeError("Soak measurement requires PostgreSQL")
    engine = create_engine(settings.database_url, connect_args={"connect_timeout": 5})
    try:
        with httpx.Client(
            base_url=f"http://127.0.0.1:{args.api_port}",
            timeout=REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,
            trust_env=False,
        ) as client:
            summary = capture(
                client,
                engine,
                duration_seconds=args.duration_seconds,
                poll_seconds=args.poll_seconds,
                output_dir=args.output_dir,
            )
    finally:
        engine.dispose()
    print(json.dumps(summary, sort_keys=True))
    if summary["verification_status"] != "READY":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
