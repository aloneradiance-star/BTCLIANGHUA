"""Database engine and ORM base. No implicit schema creation in production."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Literal

from sqlalchemy import MetaData, create_engine, event, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.orm import DeclarativeBase

from baqs.settings import Settings


class Base(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "ix": "ix_%(column_0_label)s",
            "uq": "uq_%(table_name)s_%(column_0_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "pk": "pk_%(table_name)s",
        }
    )


def make_engine(settings: Settings) -> Engine:
    return create_engine(settings.database_url, pool_pre_ping=True)


WorkerRole = Literal["collector", "classifier"]
_WORKER_NAMESPACE = 0x42415153  # BAQS; stable across versions and processes.
_WORKER_SLOTS: dict[WorkerRole, int] = {"collector": 1, "classifier": 2}


class WorkerBusy(RuntimeError):
    """Another public worker already owns the role in this database."""


class WorkerLockLost(RuntimeError):
    """The original PostgreSQL session was lost; restart the worker."""


@contextmanager
def worker_connection(engine: Engine, role: WorkerRole) -> Iterator[Connection]:
    """Keep a worker's transactions on its exclusive PostgreSQL session."""
    if engine.dialect.name != "postgresql":
        raise RuntimeError("Public worker requires PostgreSQL")
    with engine.connect() as connection:
        # The session lock must end with this context, even on exceptions.
        # Returning the physical connection to a pool would retain the lock.
        connection.detach()
        acquired = connection.scalar(
            text("SELECT pg_try_advisory_lock(:namespace, :slot)"),
            {"namespace": _WORKER_NAMESPACE, "slot": _WORKER_SLOTS[role]},
        )
        if acquired is not True:
            raise WorkerBusy(f"Public {role} already running for this database")
        connection.commit()
        owner = connection.connection.dbapi_connection

        def require_original_session(active: Connection, *_args: object) -> None:
            # SQLAlchemy can transparently reconnect after invalidation.
            # Such a replacement does not own our session-level lock.
            if active.connection.dbapi_connection is not owner:
                raise WorkerLockLost(f"Public {role} database session lost; restart required")

        event.listen(connection, "before_cursor_execute", require_original_session)
        yield connection
