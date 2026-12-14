"""Offline acceptance for delayed official archives and fail-closed reporting."""

import csv
import io
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from zipfile import ZIP_DEFLATED, ZipFile

import httpx
import pytest

from baqs.market_data.schema import INTERVAL_MS, SYMBOLS
from baqs.market_data.vision_archive import ArchiveKey, LocalArchiveReader, VisionArchiveReader
from baqs.operations import archive_day, archive_regime_replay, archive_replay
from baqs.operations.archive_day import audit_archive_day, load_archive_day, main
from baqs.operations.archive_regime_replay import replay_archive_regimes, required_warmup_archives
from baqs.operations.archive_replay import iter_replay_ticks, replay_archive_day
from baqs.settings import get_settings

DAY = date(2026, 12, 12)
AS_OF = datetime(2026, 12, 13, 10, tzinfo=UTC)
HEADER = (
    "open_time,open,high,low,close,volume,close_time,quote_volume,count,"
    "taker_buy_volume,taker_buy_quote_volume,ignore"
)
KEY = ArchiveKey("BTCUSDT", "1m", DAY)


def zip_fixture(key, *, mode="valid"):
    interval = INTERVAL_MS[key.timeframe]
    minutes = interval // 60_000
    start = key.start_ms
    body = io.StringIO()
    writer = csv.writer(body, lineterminator="\n")
    if mode == "wrong_header":
        writer.writerow(HEADER.replace("quote_volume,count", "count,quote_volume").split(","))
    elif mode not in {"headerless", "headerless_missing_first"}:
        writer.writerow(HEADER.split(","))
    for index in range(86_400_000 // interval):
        if index == 0 and mode == "headerless_missing_first":
            continue
        opening = start + index * interval
        row = [
            opening,
            "101.00",
            "104.00",
            "99.00",
            "102.25",
            minutes,
            opening + interval - 1,
            102 * minutes,
            4 * minutes,
            minutes // 2,
            0,
            0,
        ]
        row[9] = (
            f"{minutes * 5}e-1"
            if index == 5 and mode == "unsafe_numeric"
            else str(Decimal(minutes) / 2)
        )
        row[10] = 51 * minutes
        if index == 5 and mode == "missing_row":
            continue
        if index == 5 and mode == "duplicate_row":
            writer.writerow(row)
        if index == 5 and mode == "wrong_close":
            row[6] += 1
        if index == 5 and mode == "rollup_count":
            row[8] += 1
        if index == 5 and mode == "rollup_quote":
            row[7] += 1
        if index == 5 and mode == "taker_volume":
            row[10] = row[7] + 1
        if index == 86_400_000 // interval - 1 and mode == "last_high":
            row[2] = "105.00"
        writer.writerow(row)

    payload = io.BytesIO()
    with ZipFile(payload, "w", ZIP_DEFLATED) as archive:
        archive.writestr(key.filename.removesuffix(".zip") + ".csv", body.getvalue())
        if mode == "extra_member":
            archive.writestr("other.csv", "unexpected")
    return payload.getvalue()


def write_pair(path, key, *, mode="valid"):
    blob = zip_fixture(key, mode=mode)
    (path / key.filename).write_bytes(blob)
    digest = sha256(blob).hexdigest() if mode != "bad_digest" else "0" * 64
    name = key.filename if mode != "wrong_name" else "wrong.zip"
    (path / f"{key.filename}.CHECKSUM").write_text(f"{digest}  {name}\n", encoding="ascii")


@pytest.fixture
def archive_dir(tmp_path):
    for symbol in SYMBOLS:
        for timeframe in INTERVAL_MS:
            write_pair(tmp_path, ArchiveKey(symbol, timeframe, DAY))
    return tmp_path


def run_locally(path):
    return audit_archive_day(LocalArchiveReader(path), DAY, AS_OF, "LOCAL_VISION_FILES")


def test_offline_paper_pipeline_uses_verified_archives(archive_dir, capsys, monkeypatch):
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF

    def refuse_http(*args, **kwargs):
        pytest.fail("Local archive acceptance attempted an HTTP request")

    for operation in (archive_day, archive_replay, archive_regime_replay):
        monkeypatch.setattr(operation, "datetime", FixedClock)
    monkeypatch.setattr(httpx.Client, "send", refuse_http)
    monkeypatch.setenv("BAQS_ENVIRONMENT", "PAPER")
    monkeypatch.setenv("BAQS_LIVE_ENABLED", "false")
    monkeypatch.setenv("BAQS_DATABASE_URL", "sqlite:///:memory:")
    warmup = archive_dir / "warmup"
    warmup.mkdir()
    prior_keys = tuple(required_warmup_archives(DAY))
    for key in prior_keys:
        write_pair(warmup, key)

    args = ["--day", DAY.isoformat(), "--archive-dir", str(archive_dir)]
    get_settings.cache_clear()
    try:
        assert archive_day.main(args) == 0
        preflight = json.loads(capsys.readouterr().out)
        assert archive_replay.main(args) == 0
        replay = json.loads(capsys.readouterr().out)
        assert archive_regime_replay.main([*args, "--warmup-dir", str(warmup)]) == 0
        regimes = json.loads(capsys.readouterr().out)
    finally:
        get_settings.cache_clear()

    assert preflight["status"] == "VERIFIED"
    assert sum(feed["bars"] for feed in preflight["feeds"]) == 3696
    assert sum(rollup["matched"] for rollup in preflight["rollups"]) == 816
    assert replay["status"] == regimes["status"] == "REPLAYED"
    assert replay["replayed_ticks"] == 288
    assert regimes["observations"] == 576
    assert set(regimes["regimes_by_symbol"]) == SYMBOLS
    for counts in regimes["regimes_by_symbol"].values():
        assert sum(counts.values()) == 288
    assert len(regimes["warmup_sha256_by_file"]) == len(prior_keys) == 74
    assert set(regimes["warmup_sha256_by_file"]) == {key.filename for key in prior_keys}
    for report in (replay, regimes):
        assert report["preflight"]["feeds"] == preflight["feeds"]
        assert report["live_market_acceptance"] is report["execution_enabled"] is False


def test_complete_day_includes_decimal_rollups_and_delayed_provenance(archive_dir):
    report = run_locally(archive_dir)
    assert report.status == "VERIFIED"
    assert report.run_kind == "DELAYED_ARCHIVE_PAPER_PREFLIGHT"
    assert not report.live_market_acceptance
    assert not report.execution_enabled
    assert report.seconds_since_day_close == 36_000
    assert sum(p.bars for p in report.feeds) == 3696
    assert len(report.feeds) == 8
    assert all(f.status == "VERIFIED" and len(f.sha256 or "") == 64 for f in report.feeds)
    assert len(report.rollups) == 6
    assert sum(r.expected for r in report.rollups) == sum(r.matched for r in report.rollups) == 816


def test_complete_day_accepts_legacy_headerless_and_current_archives(archive_dir):
    for interval in INTERVAL_MS:
        write_pair(archive_dir, ArchiveKey("BTCUSDT", interval, DAY), mode="headerless")

    report = run_locally(archive_dir)

    assert report.status == "VERIFIED"
    assert sum(feed.bars for feed in report.feeds) == 3696
    assert sum(rollup.matched for rollup in report.rollups) == 816


@pytest.mark.parametrize(("sidecar", "expected"), [(None, "INCOMPLETE"), ("invalid", "FAILED")])
def test_archive_regime_replay_rejects_unverified_warmup(archive_dir, sidecar, expected):
    warmup = archive_dir / "warmup"
    warmup.mkdir()
    required = ArchiveKey("BTCUSDT", "5m", date(2026, 12, 11))
    if sidecar is not None:
        (warmup / (required.filename + ".CHECKSUM")).write_text(sidecar, encoding="ascii")

    report = replay_archive_regimes(
        LocalArchiveReader(archive_dir), LocalArchiveReader(warmup), DAY, AS_OF
    )

    assert report.preflight.status == "VERIFIED"
    assert report.status == expected
    assert required.filename in (report.reason or "")
    assert report.observations == 0
    assert report.observations_sha256 is None
    assert report.live_market_acceptance is report.execution_enabled is False


@pytest.mark.parametrize("mode", ["wrong_header", "headerless_missing_first"])
def test_invalid_first_csv_row_fails_validation(archive_dir, mode):
    write_pair(archive_dir, KEY, mode=mode)

    report = run_locally(archive_dir)

    assert report.status == "FAILED"
    assert report.feeds[0].status == "INVALID"


def test_incomplete_day_is_rerunnable_without_substituting_a_date(archive_dir):
    (archive_dir / KEY.filename).unlink()
    first = run_locally(archive_dir)
    assert first.status == "INCOMPLETE"
    assert [f.status for f in first.feeds].count("MISSING") == 1
    assert len(first.rollups) == 3

    write_pair(archive_dir, KEY)
    second = run_locally(archive_dir)
    assert first.day_start_utc == second.day_start_utc
    assert second.status == "VERIFIED"


@pytest.mark.parametrize(
    "mode",
    [
        "bad_digest",
        "wrong_name",
        "missing_row",
        "duplicate_row",
        "wrong_close",
        "unsafe_numeric",
        "extra_member",
        "taker_volume",
    ],
)
def test_corrupt_or_misaligned_archive_is_failed(archive_dir, mode):
    write_pair(archive_dir, KEY, mode=mode)
    report = run_locally(archive_dir)
    assert report.status == "FAILED"
    assert report.feeds[0].status == "INVALID"
    assert report.feeds[0].sha256 is None


@pytest.mark.parametrize("mode", ["rollup_count", "rollup_quote"])
def test_valid_zip_with_inconsistent_higher_interval_is_failed(archive_dir, mode):
    write_pair(archive_dir, ArchiveKey("ETHUSDT", "15m", DAY), mode=mode)
    report = run_locally(archive_dir)
    assert report.status == "FAILED"
    assert all(f.status == "VERIFIED" for f in report.feeds)
    assert sum(r.matched for r in report.rollups) == 815


@pytest.mark.parametrize("status", [401, 403, 429, 451])
def test_official_refusal_ends_run_without_another_request(status):
    requests = []

    def handle(request):
        requests.append(str(request.url))
        return httpx.Response(status)

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        report = audit_archive_day(VisionArchiveReader(client), DAY, AS_OF, "BINANCE_VISION")
    assert report.status == "FAILED"
    assert report.feeds[0].status == "UNAVAILABLE"
    assert all(f.status == "NOT_CHECKED" for f in report.feeds[1:])
    assert requests == [
        "https://data.binance.vision/data/futures/um/daily/klines/BTCUSDT/1m/"
        "BTCUSDT-1m-2026-12-12.zip.CHECKSUM"
    ]


def test_open_utc_day_is_rejected_before_access():
    class UntouchedReader:
        def read(self, key, *, checksum):
            pytest.fail("Attempted to open an archive for the current UTC day")

    with pytest.raises(ValueError, match="already closed"):
        audit_archive_day(
            UntouchedReader(), DAY, datetime(2026, 12, 12, 12, tzinfo=UTC), "LOCAL_VISION_FILES"
        )


def test_replay_releases_each_candle_once_at_its_first_eligible_tick(archive_dir):
    reader = LocalArchiveReader(archive_dir)
    preflight, verified = load_archive_day(reader, DAY, AS_OF, "LOCAL_VISION_FILES")
    assert verified is not None
    ticks = list(iter_replay_ticks(DAY, verified))
    start = KEY.start_ms
    step = INTERVAL_MS["5m"]
    assert [tick.as_of_ms for tick in ticks] == list(range(start + step, start + 86_400_001, step))
    assert [len(ticks[index].bars) for index in (0, 1, 2, 10, 11, 287)] == [12, 12, 14, 12, 16, 16]
    released = [
        (bar.candle.symbol, bar.candle.timeframe, bar.candle.open_ms)
        for tick in ticks
        for bar in tick.bars
    ]
    expected = {
        (symbol, timeframe, bar.candle.open_ms)
        for (symbol, timeframe), archive in verified.items()
        for bar in archive.bars
    }
    assert len(released) == len(set(released)) == len(expected)
    assert set(released) == expected
    for tick in ticks:
        closes = [bar.candle.close_ms for bar in tick.bars]
        assert closes == sorted(closes)
        assert tick.as_of_ms - step < min(closes) <= max(closes) == tick.as_of_ms
    report = replay_archive_day(reader, DAY, AS_OF)
    assert report.preflight == preflight
    assert report.status == "REPLAYED"
    assert report.replayed_ticks == report.expected_ticks == 288
    assert report.first_tick_utc == "2026-12-12T00:05:00+00:00"
    assert report.last_tick_utc == "2026-12-13T00:00:00+00:00"
    assert report.released_bars_by_interval == {"1m": 2880, "5m": 576, "15m": 192, "1h": 48}
    assert report.run_kind == "DELAYED_ARCHIVE_PAPER_REPLAY"
    assert report.live_market_acceptance is report.execution_enabled is False


def test_replay_is_deterministic_and_later_candles_cannot_change_earlier_ticks(archive_dir):
    reader = LocalArchiveReader(archive_dir)
    _, original = load_archive_day(reader, DAY, AS_OF, "LOCAL_VISION_FILES")
    assert original is not None
    original_digest = replay_archive_day(reader, DAY, AS_OF).replay_sha256
    tomorrow = AS_OF + timedelta(days=1)
    assert replay_archive_day(reader, DAY, tomorrow).replay_sha256 == original_digest

    # Revise the final minute high and the three corresponding higher candles.
    for timeframe in INTERVAL_MS:
        write_pair(archive_dir, ArchiveKey("BTCUSDT", timeframe, DAY), mode="last_high")
    _, revised = load_archive_day(reader, DAY, AS_OF, "LOCAL_VISION_FILES")
    assert revised is not None
    prior_ticks = list(iter_replay_ticks(DAY, original))
    revised_ticks = list(iter_replay_ticks(DAY, revised))
    assert revised_ticks[:-1] == prior_ticks[:-1]
    assert revised_ticks[-1] != prior_ticks[-1]
    assert replay_archive_day(reader, DAY, tomorrow).replay_sha256 != original_digest


@pytest.mark.parametrize(
    ("mode", "expected_status", "exit_code"),
    [("missing", "INCOMPLETE", 3), ("bad_digest", "FAILED", 1), ("rollup_count", "FAILED", 1)],
)
def test_replay_cli_outputs_no_ticks_from_unverified_day(
    archive_dir, capsys, monkeypatch, mode, expected_status, exit_code
):
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF

    monkeypatch.setattr(archive_replay, "datetime", FixedClock)
    monkeypatch.setattr(archive_replay, "get_settings", lambda: None)
    if mode == "missing":
        (archive_dir / KEY.filename).unlink()
    else:
        write_pair(archive_dir, ArchiveKey("ETHUSDT", "15m", DAY), mode=mode)
    assert (
        archive_replay.main(["--day", DAY.isoformat(), "--archive-dir", str(archive_dir)])
        == exit_code
    )
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == report["preflight"]["status"] == expected_status
    assert report["replayed_ticks"] == 0
    assert set(report["released_bars_by_interval"].values()) == {0}
    assert report["first_tick_utc"] is report["last_tick_utc"] is report["replay_sha256"] is None


def test_replay_cli_rejects_live_configuration_before_opening_archives(archive_dir, monkeypatch):
    monkeypatch.setenv("BAQS_ENVIRONMENT", "PAPER")
    monkeypatch.setenv("BAQS_LIVE_ENABLED", "true")

    def fail_if_opened(*args, **kwargs):
        pytest.fail("Opened replay inputs with live execution enabled")

    monkeypatch.setattr(archive_replay, "LocalArchiveReader", fail_if_opened)
    get_settings.cache_clear()
    try:
        with pytest.raises(SystemExit) as exc:
            archive_replay.main(["--day", DAY.isoformat(), "--archive-dir", str(archive_dir)])
        assert exc.value.code == 2
    finally:
        get_settings.cache_clear()


def test_online_adapter_only_reads_documented_origin_and_does_not_follow_redirects(archive_dir):
    requests = []

    def serve(request):
        requests.append(request)
        filename = request.url.path.rsplit("/", 1)[-1]
        if filename == KEY.filename:
            return httpx.Response(302, headers={"Location": "https://invalid.example/"})
        return httpx.Response(200, stream=httpx.ByteStream((archive_dir / filename).read_bytes()))

    with httpx.Client(transport=httpx.MockTransport(serve), follow_redirects=True) as client:
        report = audit_archive_day(VisionArchiveReader(client), DAY, AS_OF, "BINANCE_VISION")
    assert report.status == "FAILED"
    assert report.feeds[0].reason == "Official archive returned HTTP 302"
    assert len(requests) == 16
    assert all(req.url.host == "data.binance.vision" and req.method == "GET" for req in requests)


def test_offline_cli_report_and_exit_code(archive_dir, capsys, monkeypatch):
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF

    monkeypatch.setattr(archive_day, "datetime", FixedClock)
    monkeypatch.setenv("BAQS_ENVIRONMENT", "PAPER")
    monkeypatch.setenv("BAQS_LIVE_ENABLED", "false")
    try:
        get_settings.cache_clear()
        assert main(["--day", DAY.isoformat(), "--archive-dir", str(archive_dir)]) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["status"] == "VERIFIED"
        assert report["live_market_acceptance"] is False
        (archive_dir / KEY.filename).unlink()
        assert main(["--day", DAY.isoformat(), "--archive-dir", str(archive_dir)]) == 3
        assert json.loads(capsys.readouterr().out)["status"] == "INCOMPLETE"
    finally:
        get_settings.cache_clear()
