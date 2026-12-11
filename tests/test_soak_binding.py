"""Local, read-only database binding fixtures, including actual PostgreSQL sessions."""

import os
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text

from baqs.api import create_app
from baqs.db import worker_connection
from baqs.operations import paper_soak
from baqs.operations.coverage import audit_coverage
from baqs.operations.paper_soak import check_binding
from baqs.operations.soak_binding import (
    BINDING_PATH,
    KEY_FIRST,
    RunBinding,
    api_binding_present,
    binding_session,
)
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


def _api(engine: Engine) -> TestClient:
    return TestClient(
        create_app(
            settings=Settings(_env_file=None, database_url="sqlite:///:memory:"), engine=engine
        )
    )


def test_sqlite_and_unbounded_challenges_fail_closed(db_engine: Engine) -> None:
    with binding_session(db_engine) as binding:
        assert binding is None
    with _api(db_engine) as client:
        response = client.get(BINDING_PATH, params={"challenge": KEY_FIRST})
        assert response.status_code == 503
        assert response.json() == {"status": "UNAVAILABLE", "execution_enabled": False}
        assert response.headers["cache-control"] == "no-store"
        assert client.get(BINDING_PATH, params={"challenge": 1}).status_code == 422
        assert client.get(BINDING_PATH).status_code == 422


@pytest.mark.parametrize(
    "payload,code,expected",
    [
        ({"status": "MATCHED", "execution_enabled": False}, 200, "MATCHED"),
        ({"status": "UNAVAILABLE", "execution_enabled": False}, 503, "API_BINDING_UNVERIFIED"),
        ({"status": "MATCHED"}, 200, "API_BINDING_UNVERIFIED"),
        ({"status": "MATCHED", "execution_enabled": True}, 200, "UNSAFE_RESPONSE"),
        ({"status": "MATCHED", "execution_enabled": False}, 503, "API_BINDING_UNVERIFIED"),
    ],
)
def test_probe_strictly_requires_matched_safe_response(payload, code, expected) -> None:
    binding = Mock(spec=RunBinding)
    binding.key = KEY_FIRST
    binding.held.return_value = True

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == BINDING_PATH and request.method == "GET"
        assert request.url.params["challenge"] == str(KEY_FIRST)
        return httpx.Response(code, json=payload)

    with httpx.Client(
        base_url="http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
    ) as client:
        assert check_binding(client, binding) == expected


def test_probe_detects_loss_after_successful_response() -> None:
    binding = Mock(spec=RunBinding)
    binding.key = KEY_FIRST
    binding.held.side_effect = [True, False]
    with httpx.Client(
        base_url="http://127.0.0.1:8000",
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"status": "MATCHED", "execution_enabled": False})
        ),
    ) as client:
        assert check_binding(client, binding) == "LOCK_LOST"


def test_same_database_binding_and_cross_database_rejection(postgres_engine: Engine) -> None:
    # The test URL is a dedicated test database. The standard postgres database is
    # a distinct catalog in the same cluster; only read-only lock queries occur there.
    other_name = "postgres" if postgres_engine.url.database != "postgres" else "template1"
    other = create_engine(
        postgres_engine.url.set(database=other_name),
        connect_args={"options": "-c default_transaction_read_only=on"},
    )
    api_reader = create_engine(
        postgres_engine.url, connect_args={"options": "-c default_transaction_read_only=on"}
    )
    try:
        with (
            worker_connection(postgres_engine, "collector"),
            worker_connection(postgres_engine, "classifier"),
            binding_session(postgres_engine) as binding,
        ):
            assert binding is not None and binding.held()
            key = binding.key
            with _api(api_reader) as same, _api(other) as different:
                assert check_binding(same, binding) == "MATCHED"
                assert check_binding(different, binding) == "API_BINDING_UNVERIFIED"
                assert different.get(BINDING_PATH, params={"challenge": key}).status_code == 503
                assert (
                    same.get(
                        BINDING_PATH,
                        params={"challenge": KEY_FIRST if key != KEY_FIRST else KEY_FIRST + 1},
                    ).status_code
                    == 503
                )
            start = 1_735_689_600_000
            same_audit = audit_coverage(api_reader, start, start + 3_600_000, binding_key=key)
            assert same_audit["status"] in {"READY", "GAP"}
            assert (
                same_audit["database_binding_status"] == "MATCHED"
                and same_audit["read_only"] is True
            )
            assert audit_coverage(other, start, start + 3_600_000, binding_key=key) == {
                "status": "UNAVAILABLE",
                "reason": "DATABASE_BINDING_UNVERIFIED",
            }
        assert not api_binding_present(api_reader, key)
        assert not binding.held()
    finally:
        other.dispose()
        api_reader.dispose()


def test_original_backend_loss_cannot_reestablish_binding(postgres_engine: Engine) -> None:
    with binding_session(postgres_engine) as binding:
        assert binding is not None and binding.held()
        key = binding.key
        pid = binding.connection.scalar(text("SELECT pg_backend_pid()"))
        binding.connection.commit()
        with postgres_engine.connect() as control:
            assert control.scalar(text("SELECT pg_terminate_backend(:pid, 5000)"), {"pid": pid})
        assert not binding.held()
        assert not binding.held()
        assert not api_binding_present(postgres_engine, key)
        with _api(postgres_engine) as client:
            assert check_binding(client, binding) == "LOCK_LOST"


def test_actual_capture_checks_database_binding_before_observations(
    postgres_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    elapsed = 0.0

    def sleep(seconds: float) -> None:
        nonlocal elapsed
        elapsed += seconds

    monkeypatch.setattr(paper_soak, "monotonic", lambda: elapsed)
    monkeypatch.setattr(
        paper_soak, "time_ns", lambda: 1_735_689_601_000_000_000 + round(elapsed * 1_000_000_000)
    )
    monkeypatch.setattr(paper_soak, "sleep", sleep)
    other_name = "postgres" if postgres_engine.url.database != "postgres" else "template1"
    other = create_engine(postgres_engine.url.set(database=other_name))
    try:
        with _api(other) as different:
            wrong = paper_soak.capture(
                different,
                postgres_engine,
                duration_seconds=5,
                poll_seconds=5,
                output_dir=tmp_path / "wrong",
            )
        assert wrong["verification_status"] == "UNAVAILABLE"
        assert wrong["captured_samples"] == 0
        assert wrong["database_binding"]["preflight_status"] == "API_BINDING_UNVERIFIED"
        with _api(postgres_engine) as same:
            result = paper_soak.capture(
                same,
                postgres_engine,
                duration_seconds=5,
                poll_seconds=5,
                output_dir=tmp_path / "same",
            )
        assert result["capture_status"] == "COMPLETE"
        assert result["verification_status"] == "INCOMPLETE"  # no complete interval
        assert result["captured_samples"] == 1
        assert result["database_binding"]["matched_observations"] == 1
        assert result["database_audit"]["database_binding_status"] == "MATCHED"
    finally:
        other.dispose()
