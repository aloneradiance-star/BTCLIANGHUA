"""Public worker process exclusion, including actual PostgreSQL session loss."""

import asyncio
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import Mock

import pytest
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from baqs.db import WorkerBusy, WorkerLockLost, worker_connection
from baqs.market_data import runner as collector
from baqs.market_data.repository import MarketStreamStore
from baqs.models import MarketStreamState
from baqs.regime import runner as classifier
from baqs.settings import Settings


@pytest.fixture
def postgres_engine() -> Iterator[Engine]:
    url = os.environ.get("BAQS_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("PostgreSQL integration URL not provided")
    engine = create_engine(url, pool_pre_ping=True)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture
def restore_receipt(postgres_engine: Engine) -> Iterator[None]:
    with Session(postgres_engine) as session:
        existing = session.get(MarketStreamState, 1)
        previous = existing.last_message_ms if existing is not None else None
        existed = existing is not None
    try:
        yield
    finally:
        with Session(postgres_engine) as session:
            row = session.get(MarketStreamState, 1)
            if row is not None:
                if existed:
                    row.last_message_ms = previous
                else:
                    session.delete(row)
            session.commit()


def test_worker_requires_postgresql(db_engine: Engine) -> None:
    with pytest.raises(RuntimeError, match="requires PostgreSQL"):
        with worker_connection(db_engine, "collector"):
            pytest.fail("SQLite worker startup must be rejected")


def test_roles_coexist_and_lock_survives_commit_and_rollback(postgres_engine: Engine) -> None:
    with worker_connection(postgres_engine, "collector") as collecting:
        with worker_connection(postgres_engine, "classifier") as classifying:
            assert collecting.scalar(text("SELECT pg_backend_pid()")) != classifying.scalar(
                text("SELECT pg_backend_pid()")
            )
            collecting.commit()
            classifying.rollback()
            for role in ("collector", "classifier"):
                with pytest.raises(WorkerBusy, match="already running"):
                    with worker_connection(postgres_engine, role):
                        pytest.fail("A second worker must not start")

    for role in ("collector", "classifier"):
        with pytest.raises(ValueError, match="simulated failure"):
            with worker_connection(postgres_engine, role):
                raise ValueError("simulated failure")
        with worker_connection(postgres_engine, role) as restarted:
            assert restarted.scalar(text("SELECT 1")) == 1


def test_runner_contention_does_not_clear_receipt_or_start_work(
    postgres_engine: Engine, restore_receipt: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = postgres_engine.url.render_as_string(hide_password=False)
    settings = Settings(_env_file=None, database_url=url)
    client = Mock(side_effect=AssertionError("Duplicate collector attempted network setup"))
    observe = Mock(side_effect=AssertionError("Duplicate classifier attempted setup"))
    for module in (collector, classifier):
        monkeypatch.setattr(module, "get_settings", lambda: settings)
        monkeypatch.setattr(module, "configure_logging", lambda _level: None)
        monkeypatch.setattr(module, "make_engine", lambda _settings: create_engine(url))
    monkeypatch.setattr(collector.httpx, "AsyncClient", client)
    monkeypatch.setattr(classifier, "RegimeResearchService", observe)

    with worker_connection(postgres_engine, "collector") as collecting:
        with worker_connection(postgres_engine, "classifier"):
            current = time.time_ns() // 1_000_000
            MarketStreamStore(collecting).record_message(current)
            assert not collecting.in_transaction()
            with pytest.raises(WorkerBusy, match="collector"):
                asyncio.run(collector.run_collector())
            with pytest.raises(WorkerBusy, match="classifier"):
                asyncio.run(classifier.run(once=True))
            assert MarketStreamStore(postgres_engine).health()["last_message_ms"] == current
    client.assert_not_called()
    observe.assert_not_called()


def test_lost_backend_cannot_write_on_replacement_connection(
    postgres_engine: Engine, restore_receipt: None
) -> None:
    with worker_connection(postgres_engine, "collector") as owner:
        pid = owner.scalar(text("SELECT pg_backend_pid()"))
        owner.commit()
        with postgres_engine.connect() as control:
            assert control.scalar(text("SELECT pg_terminate_backend(:pid, 5000)"), {"pid": pid})

        with pytest.raises(DBAPIError):
            owner.scalar(text("SELECT 1"))
        owner.rollback()

        with worker_connection(postgres_engine, "collector") as successor:
            current = time.time_ns() // 1_000_000
            MarketStreamStore(successor).record_message(current)
            with pytest.raises(WorkerLockLost, match="session lost"):
                MarketStreamStore(owner).record_message(None)
            assert MarketStreamStore(postgres_engine).health()["last_message_ms"] == current


def test_process_kill_releases_worker_slot(postgres_engine: Engine, tmp_path: Path) -> None:
    ready = tmp_path / "worker-ready"
    code = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from baqs.db import make_engine, worker_connection\n"
        "from baqs.settings import get_settings\n"
        "engine = make_engine(get_settings())\n"
        "with worker_connection(engine, 'classifier'):\n"
        "    Path(sys.argv[1]).touch()\n"
        "    time.sleep(30)\n"
    )
    env = dict(
        os.environ,
        BAQS_DATABASE_URL=postgres_engine.url.render_as_string(hide_password=False),
        BAQS_ENVIRONMENT="PAPER",
        BAQS_LIVE_ENABLED="false",
    )
    process = subprocess.Popen([sys.executable, "-c", code, str(ready)], env=env)
    try:
        deadline = time.monotonic() + 10
        while not ready.exists() and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ready.exists() and process.poll() is None
        with pytest.raises(WorkerBusy, match="classifier"):
            with worker_connection(postgres_engine, "classifier"):
                pytest.fail("Child process still owns the slot")
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)

    deadline = time.monotonic() + 5
    while True:
        try:
            with worker_connection(postgres_engine, "classifier") as restarted:
                assert restarted.scalar(text("SELECT 1")) == 1
            break
        except WorkerBusy:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.05)
