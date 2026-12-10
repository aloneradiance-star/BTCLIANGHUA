# P3-02 / PAPER failure and recovery acceptance

The public collector, classifier and read-only API are exercised together
against migrated PostgreSQL with mocked unsigned REST and a loopback WebSocket.

## Offline integrated scenario

Run against a disposable PostgreSQL test database with permission to create
a separate test schema:

```bash
BAQS_ENVIRONMENT=PAPER BAQS_LIVE_ENABLED=false \
BAQS_TEST_POSTGRES_URL=postgresql+psycopg://baqs:baqs_dev_only@localhost:5432/baqs_test \
python -m pytest -q tests/test_paper_recovery.py
```

The fixture creates and migrates its own isolated schema and removes it after
the test. All exchange responses and the clock are controlled. Both worker
locks and database writes are real. The timeline advances from January 1
to January 2, 2025 UTC, with a 30-day 15m warm-up seeded from deterministic
fixture values. The runner tests assert:

- Eight current, continuous feeds (BTC/ETH, 1m, 5m, 15m, 1h); provisional
  and duplicate final frames cannot create extra persisted bars.
- Two pending consecutive 5m confirmations precede the RANGE switch, and
  a repeated observation of the same close creates no additional snapshot.
- An abnormal WebSocket close clears the collector receipt and the current
  read-only API becomes unavailable. A six-hour jump and a further restart
  recover the exact missing history. Missed processing intervals reset the
  classification gate before confirmation resumes.
- Terminating the collector's PostgreSQL backend prevents the old worker
  from publishing through a replacement session. The existing 30-second
  receipt expiry hides stale state, and restart preserves committed snapshots.
- Exact per-feed opening times, finalized flags and all candle fingerprints
  are checked through the end of the simulated day.

The clock is accelerated, and receipt writes are allowed for each fixture
frame so no real-time sleeping is needed for the simulated 24-hour period.
The classifier uses its supported one-observation entry point at selected
5m boundaries; skipped observation intervals are intentional. A total of
18 unique BTC/ETH snapshots and 10,280 finalized candles (including warm-up)
is required.

## API and provider outage

`GET /api/v1/health` returns HTTP 503 when database or market readiness fails.
Other market endpoints return HTTP 503 on database errors with the following
body:

```json
{
  "status": "UNAVAILABLE",
  "reason": "DATABASE_UNAVAILABLE",
  "execution_enabled": false
}
```

Docker Compose CI stops PostgreSQL, checks these responses, restarts the
database, then verifies the detailed endpoint is readable again. Invalid
query parameters retain HTTP 422. Healthy response shapes are unchanged.

A provider HTTP 451 response from public REST or a WebSocket handshake stops
the collector, releases its database session and clears the receipt when
the database is available. The adapter does not retry a 451 refusal.
The existing bounded reconnect policy applies to recoverable failures.

## Remaining real-market acceptance

The accelerated fixture validates deterministic software behavior. A
continuous real public-market observation still requires confirmed access
to the documented provider endpoints, completed history warm-up, and a
separate timed run with recorded availability, feed completeness, recovery
latency and classification coverage. These tests require no exchange
credentials, account access, or real trading capabilities.

The bounded timed-report command is documented in
[P3-03 soak measurement](P3-03_PAPER_SOAK.md).
