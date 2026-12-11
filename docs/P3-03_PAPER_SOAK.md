# P3-03 / Timed PAPER observation and exact coverage audit

The monitor is a manually started, bounded research verification command.
It samples the existing read-only HTTP API on the local host and checks the
persisted coverage of the observed UTC interval. The collector, classifier
and API are separately managed while the monitor runs.

## Run

Use a local, migrated PostgreSQL deployment in PAPER mode. The monitor's
`BAQS_DATABASE_URL` must refer to the same database as the API and workers.
The monitor now automatically checks that its database and the API share
the same PostgreSQL database at the binding checkpoints below. A genuine
market acceptance run still requires legitimate provider access, completed
historical warm-up and verified worker startup.

```bash
BAQS_ENVIRONMENT=PAPER BAQS_LIVE_ENABLED=false \
python -m baqs.operations.paper_soak \
  --api-port 8000 --duration-seconds 86400 --poll-seconds 15 \
  --output-dir evidence/paper-day
```

The API address is fixed to `http://127.0.0.1:<port>`. Duration is explicit
(1 second to 7 days), the polling interval is 5 to 300 seconds, and each
HTTP request has a five-second timeout. External HTTP endpoints, redirects
and proxy discovery are disabled for this monitor. The database audit has
a five-second connection timeout and a fifteen-second statement timeout.

### Same-database binding (P3-05)

The monitor generates a per-run random advisory-lock challenge in a
reserved one-`bigint` namespace, separate from the two-integer public
worker locks. It holds this session lock on a detached PostgreSQL
connection until the run ends, without holding a transaction open
between checks. The local API exposes `GET /api/v1/market/soak-binding`
with a bounded integer `challenge` query parameter. It uses a read-only
transaction to look for the granted exclusive challenge in `pg_locks`,
filtered to the **current database**. It never acquires a lock. It returns
only `MATCHED` (200) or `UNAVAILABLE` (503) plus `execution_enabled=false`;
the response is non-cacheable. No schema change, persistent marker,
privilege grant, database URL or database identifier is needed.

Binding is mandatory before observing, before and after each successful
sample, and around the final audit. The original lock owner must still
hold the challenge; the coverage transaction independently verifies the
challenge before and after reading coverage. A mismatch, owner-session
loss, old API without this endpoint, missing proof, or malformed response
ends the capture without accepting its coverage. The monitor never
reacquires a lost challenge during a run. An unsafe response still stops
immediately, without any further probe or audit. The five-second HTTP
timeout and the five-second binding SQL statement timeout apply per check;
binding overhead counts against the scheduled observation time.

The sample ledger records `database_binding_status`, and the summary
reports the binding method, preflight and last statuses, and number of
matched observations. Neither includes the challenge itself. The
ephemeral challenge is not a credential and can appear in ordinary local
HTTP access logs. All session locks release when the session closes.

This protects against accidental cross-database pairing in a single
local API deployment and detects lock loss at the checkpoints. It is
not authentication against a malicious API/database operator, an
attestation of provider provenance, a proof of continuous connectivity,
or a guarantee for a proxy dispatching requests to multiple databases.
Use one trusted local API implementation and the same direct PostgreSQL
database for all workers and the monitor. Do not deploy this verification
against replay fixtures as a real-market acceptance.

Choose a new output directory for each run. Existing evidence is preserved.
`samples.jsonl` contains one sanitized observation per completed polling
attempt and is flushed after each observation. `summary.json` is finalized
atomically at the end; normal interruption (Ctrl-C) produces a partial
report. An abrupt process termination may leave only the sample ledger.

## Measurement

- The schedule uses elapsed monotonic time, and the UTC wall clock is
  separately recorded. Slow requests skip elapsed slots rather than cause
  catch-up bursts. The report exposes planned, captured and missed slots.
  An active final HTTP probe may extend past the scheduling horizon.
- Each observation records HTTP statuses, database/market health, collector
  receipt, eight feed statuses with latest opens and gap counts, two
  current 5m regime statuses and close times, and the measured probe duration.
  Failed requests, malformed or stale data and inconsistent flags are
  classified explicitly. No raw response payload or database URL is retained.
- Ready fractions use completed polling attempts as their denominator.
  Sampling completeness uses the planned slot count. The report includes
  per-feed and per-symbol fractions and deduplicated current 5m close counts.
- A recovery interval runs from the first observed unavailable poll to the
  first subsequent observed ready poll. An unresolved incident includes
  its last observed point. These are sampled estimates; transitions and
  outages between polls are unobserved, and HTTP probes are sequential.
- An explicit enabled execution or signal flag stops the capture and
  skips the database audit. A detected wall/monotonic disagreement greater
  than one second makes the UTC window audit unavailable.

## Persisted coverage

The end-of-run audit uses one PostgreSQL REPEATABLE READ, READ ONLY
transaction. It verifies read-only mode before queries.
For each feed, only intervals whose open and exclusive close are fully
enclosed by the measured UTC window are included. The existing exact
candle history readiness check supplies required/present bars, invalid
metadata and first missing open. The upper bound is capped at the requested
scheduling horizon.

For each symbol and fully enclosed 5m interval, the audit expects one
`rules-0.1` snapshot at the aligned close. It verifies the source 5m
boundary, stored gate state, 15m/1h as-of boundaries and safety flags.
The report includes expected, present, valid, missing and invalid snapshot
counts. A window without a complete interval is labeled
`INSUFFICIENT_INTERVAL`. A database error makes the audit `UNAVAILABLE`.
This final coverage can include candles subsequently repaired by backfill;
it measures persisted completeness as of the final database snapshot.

## Result and exit status

- `capture_status=COMPLETE` means the scheduling horizon was reached.
- `verification_status=READY` requires all scheduled slots captured,
  market and both current classifications ready in every observation,
  every database binding check matched, a complete bound persisted
  coverage audit, and no unsafe response or detected
  clock discontinuity.
- `DEGRADED` records observed or persisted quality failures.
  `INCOMPLETE` records missing samples, interruption or insufficient
  complete intervals. `UNAVAILABLE` records an unavailable audit or
  explicitly unsafe response. Exit code 0 requires READY; other measured
  outcomes return 2 with evidence.
- `capture_status=BINDING_UNVERIFIED` and `verification_status=UNAVAILABLE`
  mean the API/monitor database or audit binding could not be established
  or persisted through the capture; any partial ledger remains evidence
  of an unsuccessful run.

This is a strict engineering verification result for the observed interval.
It does not provide continuous uptime guarantees, strategy validation or
trading authorization.

## Offline verification

```bash
python -m pytest -q tests/test_paper_soak.py tests/test_soak_binding.py
```

With the dedicated PostgreSQL test URL configured as in P3-02, the
integrated fixture also verifies observed health before/after outages and
the exact audit of complete, missing and corrupt fixture records:

```bash
python -m pytest -q tests/test_paper_recovery.py tests/test_soak_binding.py
```

The timed CLI does not start exchange workers. Real public-market soak
acceptance remains separate from the offline tests and requires confirmed
public API access.
