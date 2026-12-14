"""Read bounded, checksum-verified official Binance USD-M daily kline files."""

import csv
import io
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, localcontext
from hashlib import sha256
from itertools import chain
from pathlib import Path
from typing import Protocol
from zipfile import BadZipFile, ZipFile
from zlib import error as DecompressionError

import httpx

from baqs.market_data.schema import INTERVAL_MS, SYMBOLS, FinalCandle, InvalidCandle, from_rest_row

VISION_ORIGIN = "https://data.binance.vision"
DAY_MS = 86_400_000
_ZIP_LIMIT = 1_048_576
_CSV_LIMIT = 2_097_152
_CHECKSUM_LIMIT = 512
_HEADER = (
    "open_time,open,high,low,close,volume,close_time,quote_volume,count,"
    "taker_buy_volume,taker_buy_quote_volume,ignore"
).split(",")
_UINT = re.compile(r"[0-9]{1,16}")
_DECIMAL = re.compile(r"[0-9]{1,20}(?:\.[0-9]{1,18})?")


class ArchiveError(ValueError):
    """A day archive could not be verified."""


class ArchiveMissing(ArchiveError):
    """An expected ZIP or checksum is not available."""


class ArchiveUnavailable(ArchiveError):
    """An archive could not be retrieved."""


class ArchiveAccessRestricted(ArchiveUnavailable):
    """The origin refused or rate-limited access. Stop the current run."""


@dataclass(frozen=True, slots=True)
class ArchiveKey:
    symbol: str
    timeframe: str
    day: date

    def __post_init__(self) -> None:
        if self.symbol not in SYMBOLS or self.timeframe not in INTERVAL_MS:
            raise ArchiveError("Unsupported archive instrument or interval")

    @property
    def filename(self) -> str:
        return f"{self.symbol}-{self.timeframe}-{self.day.isoformat()}.zip"

    @property
    def path(self) -> str:
        return f"/data/futures/um/daily/klines/{self.symbol}/{self.timeframe}/{self.filename}"

    @property
    def start_ms(self) -> int:
        return (
            int(datetime(self.day.year, self.day.month, self.day.day, tzinfo=UTC).timestamp())
            * 1000
        )


class ArchiveReader(Protocol):
    def read(self, key: ArchiveKey, *, checksum: bool) -> bytes: ...


class LocalArchiveReader:
    """Read the named ZIP and sidecar from a local research directory."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def read(self, key: ArchiveKey, *, checksum: bool) -> bytes:
        suffix = ".CHECKSUM" if checksum else ""
        limit = _CHECKSUM_LIMIT if checksum else _ZIP_LIMIT
        try:
            with (self.directory / (key.filename + suffix)).open("rb") as stream:
                return _bounded(stream.read(limit + 1), limit)
        except FileNotFoundError as exc:
            raise ArchiveMissing("ZIP or checksum is missing") from exc
        except OSError as exc:
            raise ArchiveUnavailable("Cannot read local archive file") from exc


class VisionArchiveReader:
    """Read official archive objects only, with no redirects or other endpoints."""

    def __init__(self, client: httpx.Client) -> None:
        self.client = client

    def read(self, key: ArchiveKey, *, checksum: bool) -> bytes:
        suffix = ".CHECKSUM" if checksum else ""
        limit = _CHECKSUM_LIMIT if checksum else _ZIP_LIMIT
        try:
            with self.client.stream(
                "GET", VISION_ORIGIN + key.path + suffix, follow_redirects=False
            ) as response:
                status = response.status_code
                if status == 404:
                    raise ArchiveMissing("ZIP or checksum has not been published")
                if status in {401, 403, 429, 451}:
                    raise ArchiveAccessRestricted(f"Official archive returned HTTP {status}")
                if status != 200:
                    raise ArchiveUnavailable(f"Official archive returned HTTP {status}")
                if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                    raise ArchiveUnavailable("Unexpected archive transfer encoding")
                data = bytearray()
                for chunk in response.iter_raw(chunk_size=16_384):
                    data.extend(chunk)
                    if len(data) > limit:
                        raise ArchiveError("Archive object exceeds size limit")
                return bytes(data)
        except httpx.HTTPError as exc:
            raise ArchiveUnavailable("Official archive request failed") from exc


def _bounded(data: bytes, limit: int) -> bytes:
    if len(data) > limit:
        raise ArchiveError("Archive object exceeds size limit")
    return data


@dataclass(frozen=True, slots=True)
class ArchivedKline:
    candle: FinalCandle
    taker_buy_base: Decimal
    taker_buy_quote: Decimal

    def fingerprint(self) -> tuple[object, ...]:
        return (*self.candle.fingerprint(), self.taker_buy_base, self.taker_buy_quote)


@dataclass(frozen=True, slots=True)
class VerifiedArchive:
    digest: str
    bars: tuple[ArchivedKline, ...]


def verify_archive(reader: ArchiveReader, key: ArchiveKey) -> VerifiedArchive:
    try:
        checksum = _bounded(reader.read(key, checksum=True), _CHECKSUM_LIMIT).decode("ascii")
    except UnicodeError as exc:
        raise ArchiveError("Checksum is not ASCII") from exc

    match = re.fullmatch(r"([0-9a-fA-F]{64})[ \t]+\*?" + re.escape(key.filename), checksum.strip())
    if match is None:
        raise ArchiveError("Checksum does not identify the requested ZIP")
    blob = _bounded(reader.read(key, checksum=False), _ZIP_LIMIT)
    digest = sha256(blob).hexdigest()
    if digest != match[1].lower():
        raise ArchiveError("ZIP SHA-256 mismatch")
    return VerifiedArchive(digest, _parse_archive(key, blob))


def _parse_archive(key: ArchiveKey, blob: bytes) -> tuple[ArchivedKline, ...]:
    member_name = key.filename.removesuffix(".zip") + ".csv"
    try:
        with ZipFile(io.BytesIO(blob)) as archive:
            if archive.namelist() != [member_name]:
                raise ArchiveError("ZIP must contain only its named CSV")
            info = archive.getinfo(member_name)
            if info.file_size > _CSV_LIMIT:
                raise ArchiveError("Archive CSV exceeds size limit")
            with archive.open(info) as raw:
                payload = _bounded(raw.read(_CSV_LIMIT + 1), _CSV_LIMIT)
        with io.StringIO(payload.decode("utf-8-sig"), newline="") as stream:
            return _parse_csv(key, stream)
    except (OSError, BadZipFile, DecompressionError, RuntimeError, UnicodeError, csv.Error) as exc:
        raise ArchiveError("Invalid archive ZIP or CSV") from exc


def _parse_csv(key: ArchiveKey, stream: io.StringIO) -> tuple[ArchivedKline, ...]:
    step = INTERVAL_MS[key.timeframe]
    start = key.start_ms
    end = start + DAY_MS
    reader = csv.reader(stream, strict=True)
    first = next(reader, None)
    if first is None:
        raise ArchiveError("Archive CSV is empty")
    # Older official files start with the midnight kline. Validate that row
    # with the same field and timestamp checks applied to all following rows.
    rows = reader if first == _HEADER else chain((first,), reader)
    bars: list[ArchivedKline] = []
    for row in rows:
        expected_open = start + len(bars) * step
        if expected_open >= end:
            raise ArchiveError("Archive has excess rows")
        if (
            len(row) != len(_HEADER)
            or any(_UINT.fullmatch(row[i]) is None for i in (0, 6, 8))
            or any(_DECIMAL.fullmatch(row[i]) is None for i in (1, 2, 3, 4, 5, 7, 9, 10))
            or row[11] != "0"
        ):
            raise ArchiveError("Malformed USD-M kline row")
        if int(row[0]) != expected_open or int(row[6]) != expected_open + step - 1:
            raise ArchiveError("Missing, duplicate, unordered or misaligned UTC candle")

        # Vision USD-M klines carry the documented futures REST row layout. Reuse the
        # strict decoder for value validation but never persist these as REST candles.
        try:
            parsed = from_rest_row(
                key.symbol,
                key.timeframe,
                [int(row[0]), *row[1:6], int(row[6]), row[7], int(row[8])],
                end,
            )
        except InvalidCandle as exc:
            raise ArchiveError("Invalid candle values") from exc
        if parsed is None:
            raise ArchiveError("Archive contains a forming candle")
        taker_base, taker_quote = Decimal(row[9]), Decimal(row[10])
        if taker_base > parsed.volume or taker_quote > parsed.quote_volume:
            raise ArchiveError("Taker volume exceeds aggregate candle volume")
        bars.append(ArchivedKline(parsed, taker_base, taker_quote))

    if len(bars) != DAY_MS // step:
        raise ArchiveError("Archive does not cover the complete UTC day")
    return tuple(bars)


def count_matching_rollups(
    minutes: tuple[ArchivedKline, ...],
    reference: tuple[ArchivedKline, ...],
    interval: str,
) -> int:
    per_group = INTERVAL_MS[interval] // INTERVAL_MS["1m"]
    matches = 0
    with localcontext() as context:
        context.prec = 50
        for index, expected in enumerate(reference):
            group = minutes[index * per_group : (index + 1) * per_group]
            candles = [item.candle for item in group]
            observed = (
                candles[0].open,
                max(candle.high for candle in candles),
                min(candle.low for candle in candles),
                candles[-1].close,
                sum((candle.volume for candle in candles), Decimal(0)),
                sum((candle.quote_volume for candle in candles), Decimal(0)),
                sum(candle.trade_count for candle in candles),
                sum((item.taker_buy_base for item in group), Decimal(0)),
                sum((item.taker_buy_quote for item in group), Decimal(0)),
            )
            matches += (
                candles[0].open_ms == expected.candle.open_ms
                and candles[-1].close_ms == expected.candle.close_ms
                and observed == expected.fingerprint()
            )
    return matches
