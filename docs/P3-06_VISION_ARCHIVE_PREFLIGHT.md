# P3-06 / Binance Vision day validation for delayed PAPER research

Use this manual preflight to qualify one closed UTC day of BTCUSDT and ETHUSDT USD-M
archived candles. It requires no database. Output covers the delayed archive stage of PAPER
research. Real-time acceptance is tracked separately in
[Issue #32](https://github.com/aloneradiance-star/BTCLIANGHUA/issues/32).

## Run

For an offline run, place the eight ZIPs and their eight official `.CHECKSUM` sidecars in a
single directory. Each pair follows `<SYMBOL>-<INTERVAL>-<YYYY-MM-DD>.zip` and
`<SYMBOL>-<INTERVAL>-<YYYY-MM-DD>.zip.CHECKSUM`. Use BTCUSDT and ETHUSDT and the
`1m`, `5m`, `15m` and `1h` intervals. The verifier accepts the exact current CSV
header and older files whose first row is the midnight candle.

```bash
python -m baqs.operations.archive_day --day 2026-12-12 --archive-dir ./vision-files
```

For opt-in online verification, the following command directly fetches the same files
from the official **historical archive**. Review the
[Binance Vision dataset terms](https://github.com/binance/binance-public-data/blob/master/TERMS_AND_CONDITIONS.md)
before access.

```bash
python -m baqs.operations.archive_day --day 2026-12-12 --fetch
```

The two input options are mutually exclusive. Both require valid PAPER settings and a
fully elapsed UTC date. Online mode restricts requests to the eight daily kline ZIP paths
and their sidecars on `https://data.binance.vision`. It disables redirects,
environment proxy discovery, and credential use. An access denial stops the run.
Nothing is downloaded at startup. The command does not save raw rows, modify the
collector database or emit a collector heartbeat.

## Read the report

The JSON records the requested UTC boundaries, the UTC observation time and
`seconds_since_day_close`. That age describes when verification started. It is not
delivery latency or a publication timestamp. The report marks every run
`DELAYED_ARCHIVE_PAPER_PREFLIGHT` and sets `live_market_acceptance` and
`execution_enabled` to false.

- **VERIFIED**, exit 0. All eight sidecars named their matching ZIPs and the computed
  SHA-256 digests agreed. Each archive held its one named CSV, all intervals in UTC order,
  and valid closed candles. Cross-checks from 1m to 5m, 15m and 1h agreed on OHLC,
  base and quote volume, trade count, taker-buy volumes and opening/closing boundaries.
- **INCOMPLETE**, exit 3. At least one expected ZIP or checksum is unavailable locally
  or returned HTTP 404. Correct the local file set or wait for the official publication,
  then rerun the **same date**. The preflight never falls back to a different date.
- **FAILED**, exit 1. An input was inconsistent, too large, unreadable, inaccessible,
  or disagreed with its reference. A failure takes precedence over missing files.
- **Usage/configuration error**, exit 2. The arguments, UTC date or PAPER settings
  were invalid. No archive objects were read.

Per-file source digests document the observed archive revision, which Binance may later
update. The [archive specification](https://github.com/binance/binance-public-data)
documents archive creation cadence and checksums. There is no funding settlement
validation, strategy promotion, elapsed 24-hour soak, or production API change in this
preflight.

## Offline tests

```bash
python -m pytest -q tests/test_archive_day.py
ruff check .
ruff format --check .
mypy src
```

Fixtures cover exact rollups, missing and invalid files, tampered checksums, malformed
candles, and terminal access refusal. Test execution requires no network.
