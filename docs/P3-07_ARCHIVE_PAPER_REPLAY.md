# P3-07 / Offline replay of a verified Binance Vision day

Use PAPER settings with live execution disabled. Put the eight BTCUSDT and ETHUSDT
USD-M daily kline ZIPs and eight sidecars in one local directory. See the
[archive preflight guide](P3-06_VISION_ARCHIVE_PREFLIGHT.md) for filenames and
verification requirements.

```bash
python -m baqs.operations.archive_replay --day 2026-12-12 --archive-dir ./vision-files
```

The command verifies the entire requested UTC day and uses those same in-memory
bars for replay. Each historical clock tick releases candles with an exclusive
close boundary after the previous tick and at or before the current tick.
The first tick is 00:05:00 UTC and the last is 00:00:00 UTC on the next calendar
day. A candle closing on a tick boundary appears in that tick. Every supported
interval follows this rule, including the hourly candles.

The JSON report includes the preflight results and source ZIP digests, the first
and last historical tick, the processed tick count, the number of candles released
by interval and a deterministic digest over the ordered tick and candle values.
The digest excludes the real time at which the preflight ran. The command reads
local files, keeps data in memory and emits only the summary to stdout.

| Outcome | Exit code | Released ticks |
| --- | --- | --- |
| `REPLAYED` | 0 | 288 |
| `INCOMPLETE` | 3 | 0 |
| `FAILED` | 1 | 0 |
| Usage/configuration error | 2 | 0 |

A successful report covers historical candle delivery to the replay clock.
Classifier warm-up, strategy decisions, fills and funding accounting require
separate inputs and acceptance. The 288 ticks run as fast as the machine can
process them. Live market access and 24-hour service acceptance are tracked
in [Issue #32](https://github.com/aloneradiance-star/BTCLIANGHUA/issues/32).

```bash
python -m pytest -q tests/test_archive_day.py
ruff check .
ruff format --check .
mypy src
```
