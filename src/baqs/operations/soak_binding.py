"""Ephemeral same-database challenge for a local PAPER monitor run."""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from secrets import randbits

from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

# One-bigint advisory key space; public worker roles use two-int keys.
KEY_FIRST = 0x4241 << 48
KEY_LAST = KEY_FIRST + (1 << 48) - 1
BINDING_PATH = "/api/v1/market/soak-binding"


def binding_present(connection: Connection, key: int, *, owner_only: bool = False) -> bool:
    """Read cluster-wide lock catalog, strictly scoped to the current database."""
    if connection.dialect.name != "postgresql" or not KEY_FIRST <= key <= KEY_LAST:
        return False
    return (
        connection.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks "
                "WHERE locktype='advisory' AND granted AND mode='ExclusiveLock' "
                "AND objsubid=1 AND classid::bigint=:high AND objid::bigint=:low "
                "AND database=(SELECT oid FROM pg_catalog.pg_database "
                "WHERE datname=current_database()) AND (NOT :owner OR pid=pg_backend_pid()))"
            ),
            {"high": key >> 32, "low": key & 0xFFFFFFFF, "owner": owner_only},
        )
        is True
    )


def _begin_read_only(connection: Connection) -> None:
    connection.execute(text("SET TRANSACTION READ ONLY"))
    connection.execute(text("SET LOCAL statement_timeout = '5s'"))


def api_binding_present(engine: Engine, key: int) -> bool:
    if engine.dialect.name != "postgresql":
        return False
    with engine.connect() as connection, connection.begin():
        _begin_read_only(connection)
        return binding_present(connection, key)


@dataclass(frozen=True)
class RunBinding:
    connection: Connection
    key: int

    def held(self) -> bool:
        if self.connection.closed or self.connection.invalidated:
            return False
        try:
            with self.connection.begin():
                _begin_read_only(self.connection)
                return binding_present(self.connection, self.key, owner_only=True)
        except (SQLAlchemyError, OSError):
            return False


@contextmanager
def binding_session(engine: Engine) -> Iterator[RunBinding | None]:
    """Hold one nonblocking session lock; no writes, grants, or persisted identity."""
    if engine.dialect.name != "postgresql":
        yield None
        return
    with engine.connect() as connection:
        # Do not return the lock-owning physical session to the connection pool.
        connection.detach()
        key = KEY_FIRST + randbits(48)
        with connection.begin():
            _begin_read_only(connection)
            acquired = connection.scalar(
                text("SELECT pg_try_advisory_lock(CAST(:key AS bigint))"), {"key": key}
            )
        if acquired is not True:
            yield None
            return
        yield RunBinding(connection, key)
