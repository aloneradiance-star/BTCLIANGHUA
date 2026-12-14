# BAQS — BTC/ETH Adaptive Quant System

Research infrastructure for public Binance USDⓈ-M futures market data. **Not a live trading bot.** No private API clients or execution endpoints exist in Phase 1.

## Scope and safeguards
- Symbols: `BTCUSDT`, `ETHUSDT`.
- Default mode: `PAPER`. A `BAQS_LIVE_ENABLED=true` value makes startup fail.
- Read-only API; no exchange keys, no account access, no order placement.
- The health endpoint returns `503 DEGRADED` when the required database schema cannot be read.
- Rules and thresholds are research hypotheses, not validated profits.
- Do not use this project to circumvent account eligibility or jurisdictional restrictions.

## Local development (Python 3.12+)
```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'
cp .env.example .env
docker compose up -d db
alembic upgrade head
uvicorn baqs.api:app --reload
```
Open `http://127.0.0.1:8000/docs`. API endpoints are read-only:
`GET /api/v1/health`, `GET /api/v1/market/health`,
`GET /api/v1/market/history-readiness`, `GET /api/v1/market/candles`, and
`GET /api/v1/market/regimes?timeframe=5m`. The regime endpoint defaults to
`5m`, accepts `1m`, `5m`, `15m`, or `1h`, and only returns a snapshot for
the requested timeframe; a missing timeframe is explicitly `UNAVAILABLE`.
Application logs in the `baqs` namespace are JSON lines on stderr. Uvicorn
access/error logging keeps the server's own logging configuration.

The database begins empty. Public market ingestion is implemented in Issue #2,
historical coverage is gated by Issue #9, and market classification remains Issue #4.
The history-readiness endpoint reports candle coverage only, not alpha or trading signals.
On empty data, endpoints must report unavailable data, not fabricated signals.

## Opt-in public Binance market collector
After `alembic upgrade head`, in a separate process run:
```bash
python -m baqs.market_data.runner
```
Only public REST time/klines and public WebSocket `/market/stream` are used.
This research collector is **not enabled automatically** by the API server.
Both continuous public workers require a direct PostgreSQL database and
acquire separate session locks. A second collector or classifier on the
same database exits immediately. Restart a worker after database session
loss; it cannot continue writing on a replacement connection.
An explicit public HTTP 451 refusal stops the collector and clears its
receipt. Verify the provider's access conditions before restarting.
See `docs/P1-02_PUBLIC_DATA.md` for finalized-candle rules, gap repair and
limitations. The `GET /api/v1/market/health` endpoint reports the collector
connection status and per-feed candle quality. `GET /api/v1/health` returns
HTTP 503 when the collector is unavailable or any feed has missing, stale
or gapped data.
The read-only market endpoints return HTTP 503 with
`reason=DATABASE_UNAVAILABLE` if a database operation fails.

## Docker development
```bash
docker compose up --build
```
The api container applies the Phase 1 schema then starts port 8000. The database credentials in the compose file are local development examples, **not production credentials**.

## Tests
```bash
python -m pytest -q
ruff check .
ruff format --check .
mypy src
```
Tests use offline SQLite fixtures; no network or Binance credentials are required.
See [P3-02 PAPER recovery](docs/P3-02_PAPER_RECOVERY.md) for the
PostgreSQL/loopback exchange outage-recovery test and the real-market
acceptance boundary.
For a bounded real-time read-only observation of the local PAPER stack:
```bash
python -m baqs.operations.paper_soak --duration-seconds 86400 --poll-seconds 15 --output-dir evidence/paper-day
```
See [P3-03 soak measurement](docs/P3-03_PAPER_SOAK.md) for prerequisites,
coverage audit, report interpretation and exit status. The P3-05 monitor
requires automatic same-PostgreSQL-database binding to the API and final
audit, and preserves failure evidence if the binding is lost. This check
is local-only and does not establish provider access. Offline test:
```bash
python -m pytest -q tests/test_paper_soak.py tests/test_soak_binding.py
```

For a delayed PAPER data preflight of one closed UTC day:

```bash
python -m baqs.operations.archive_day --day 2026-12-12 --archive-dir ./vision-files
python -m pytest -q tests/test_archive_day.py
```

See [P3-06 archive preflight](docs/P3-06_VISION_ARCHIVE_PREFLIGHT.md) for the
official historical archive option, file naming, exit codes and verification scope.

Replay a verified day from local archives on a historical 5-minute clock:

```bash
python -m baqs.operations.archive_replay --day 2026-12-12 --archive-dir ./vision-files
python -m pytest -q tests/test_archive_day.py
```

See [P3-07 delayed archive replay](docs/P3-07_ARCHIVE_PAPER_REPLAY.md) for the
close-time rules and report.

To replay the market-regime classifier with verified archives from prior UTC days:

```bash
python -m baqs.operations.archive_regime_replay --day 2026-12-12 \
  --archive-dir ./vision-files --warmup-dir ./vision-warmup
python -m pytest -q tests/test_archive_day.py tests/test_archive_regime_replay.py
```

See [P3-08 archive regime replay](docs/P3-08_ARCHIVE_REGIME_REPLAY.md) for
the required files and output.

Migration smoke test (SQLite) using a temporary file:
```bash
BAQS_DATABASE_URL=sqlite:////tmp/baqs-migration-smoke.db alembic upgrade head
```

## Engineering
See `AGENTS.md`, `docs/PHASE1_CODEX_BRIEF.md` and Issue #1. Schema migrations live in `migrations/`. Phase 1 now includes public REST/WebSocket ingestion, deterministic indicators and a research-only six-state classifier. A real-money phase requires separate risk, compliance and user authorization gates.

## Phase 1 / Six-state market regime (Issue #4)
After completing the **explicit public 30-day backfill** (see
`docs/P1-02A_HISTORY_READINESS.md`) and running the public data collector,
manually run one research observation:
```bash
python -m baqs.regime.runner --once
```
Optional continuous research-only polling:
```bash
python -m baqs.regime.runner --poll-seconds 15
```
`GET /api/v1/market/regimes?timeframe=5m` returns the latest verified
research state or `UNAVAILABLE` with a reason when the latest snapshot or
required candles are unavailable, or the collector connection is unhealthy.
Other supported timeframe values expose historical snapshots only. Output is
**not** a trade order, not a calibrated probability and not an investment
recommendation. See `docs/P1-04_REGIME_CLASSIFIER.md`.

## Phase 2 / P2-01 offline S01 backtesting

P2-01 adds a pure Decimal event-driven simulator and the research-only
`S01TrendPullbackStrategy`. See `docs/P2-01_BACKTEST_ENGINE.md`.
Signals use completed 15m/1h bars and may fill no earlier than the next 1m
open. Fee, adverse slippage and a complete funding-event manifest are required.
No HTTP write endpoint, private exchange API, live order or leverage is present.
P1-02A provides public 15m/1h history; P2-02 adds explicit 1m execution
bars and historical funding/mark-price events for backtests, subject to the
backtest-readiness gate. A CI pass is not a profitability result.

## P2-02 / Public historical backtest data

Manual public 1m execution-history backfill (default 43,200 bars / 30 days;
explicit interval-aligned UTC ranges are supported up to 90 days):
```bash
python -m baqs.market_data.backfill --timeframe 1m --symbols BTCUSDT ETHUSDT
# Optional explicit range:
python -m baqs.market_data.backfill --timeframe 1m --symbols BTCUSDT ETHUSDT --start-ms <START_MS> --end-ms <END_MS>
```
Use the exact `start_ms` and `anchored_end_ms` printed in the candle backfill
report for the matching funding window:
```bash
python -m baqs.market_data.funding_backfill --start-ms <START_MS> --end-ms <END_MS>
```
The official public funding endpoint supplies `fundingRate`, `fundingTime`,
associated `markPrice` and `rateType`. Readiness is exposed at
`GET /api/v1/market/backtest-readiness?start_ms=...&end_ms=...`.
Missing 1m candles, missing funding rows, altered source fingerprints or an
incomplete coverage manifest keep the result UNAVAILABLE. No private API or
trading order path is introduced.

## P2-03 / S01 historical research replay

See [the historical replay guide](docs/P2-03_S01_HISTORICAL_BACKTEST.md) for
the exact data window, indicator warm-up, funding manifest, and
`python -m baqs.backtest.research` command with explicit costs.
Run the offline acceptance tests with:

```bash
python -m pytest -q tests/test_s01_research.py
```

## P2-04 / Frozen-parameter S01 walk-forward validation

P2-04 adds bounded 90-day explicit public-history ranges and a chronological
walk-forward runner. Backfill 1m, 15m and 1h data first, then create a complete
funding manifest for each exact fold. Run at least two explicit fee/slippage
scenarios; do not infer the exchange fee tier:
```bash
python -m baqs.backtest.walk_forward --symbol BTCUSDT --start-ms <EVAL_START_MS> --end-ms <EVAL_END_MS> --fold-count 3 --minimum-trades-per-fold 5 --cost-scenario base:5:2 --cost-scenario stress:10:10
```
Run BTCUSDT and ETHUSDT separately. The report uses frozen S01-0.1 thresholds,
strict chronological folds and exact funding manifests. `READY` means the
data and minimum sample gates passed; it is not a profitability or robustness
claim. The report includes per-fold counts from the six-state candidate rules
and marks the robustness assessment NOT_MADE.
Add `--trade-archive-manifest /path/to/trade-archives.json` to either research
CLI when a documented daily Binance USD-M trade file can resolve funding and
exit order within the same minute. Run the offline verification with
`python -m pytest -q tests/test_trade_archive.py`.

See `docs/P2-04_WALK_FORWARD_VALIDATION.md` for the 90-day window layout,
per-fold funding preparation and aggregation limitations.
