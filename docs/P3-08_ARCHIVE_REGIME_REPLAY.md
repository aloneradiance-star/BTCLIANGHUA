# P3-08 / Offline regime replay with verified warm-up

Provide the eight target-day archives and their checksums described in the
[archive preflight guide](P3-06_VISION_ARCHIVE_PREFLIGHT.md). Also provide the
following daily ZIP and checksum pairs for each of BTCUSDT and ETHUSDT.
Count backward from the day before the requested UTC date.

| Interval | Prior UTC days | Bars held per symbol at each tick |
| --- | ---: | ---: |
| 5m | 1 | 3 |
| 15m | 31 | 2,920 |
| 1h | 5 | 120 |

```bash
python -m baqs.operations.archive_regime_replay --day 2026-12-12 \
  --archive-dir ./vision-files --warmup-dir ./vision-warmup
```

The command reads local files under PAPER settings. It checks the SHA-256,
CSV rows and complete UTC coverage of each of the 74 warm-up archives. The
target day's eight archives also undergo the cross-interval rollup checks.
All required files must verify before the replay clock starts. Supply the
original Binance Vision checksums alongside the previously downloaded ZIPs.

At each five-minute tick, the classifier uses the same fixed-size windows,
features and confirmation gate as the PAPER regime service. An archived bar
can enter the window at its exclusive close boundary. Warm-up initializes
market features. Each symbol's confirmation gate starts at `TRANSITION` and
advances from the first target-day tick.

A successful JSON report records 576 observations for 288 historical ticks
across two symbols, per-regime counts, the input archive digests and a digest
of the ordered observations. Missing inputs return `INCOMPLETE` with exit 3.
An invalid archive or an unavailable classifier returns `FAILED` with exit 1.
Both outcomes report zero observations. Invalid arguments and settings exit 2.

The run provides historical classification evidence for private, non-production
research. It leaves the database, API and live workers outside the replay.
The report sets `execution_enabled` and `live_market_acceptance` to false.
The live data and 24-hour service gate is tracked in
[Issue #32](https://github.com/aloneradiance-star/BTCLIANGHUA/issues/32).
