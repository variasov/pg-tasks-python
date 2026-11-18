"""Integration tests: full task lifecycle against a real PostgreSQL.

These tests require a running PostgreSQL with the pg_tasks extension
installed. The connection string is fixed to the local test database.
"""

import itertools
import logging

import psycopg
import psycopg.rows
import pytest
from pg_tasks import RetryingTask
from pg_tasks.queries import Queries

CONN_INFO = "postgres://test:test@127.0.0.1:5432/test"
SCHEMA = "tests"

_TEMP_FAILURE = "temporary failure"
_UNEXPECTED_FAILURE = "unexpected failure"

_table_counter = itertools.count()


@pytest.fixture(scope="module")
def db() -> psycopg.Connection:
    conn = psycopg.connect(CONN_INFO, autocommit=True)
    conn.execute(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
    conn.execute(f'CREATE SCHEMA "{SCHEMA}"')
    yield conn
    conn.execute(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
    conn.close()


@pytest.fixture
def task_queue(db: psycopg.Connection) -> Queries:
    """Create and register an isolated task table for one test."""
    table = f"do_something_{next(_table_counter)}"
    db.execute(
        f"""
        CREATE TABLE "{SCHEMA}"."{table}" (
            LIKE tasks.template
                INCLUDING DEFAULTS
                INCLUDING IDENTITY
                INCLUDING INDEXES,
            payload text
        )
        """,
    )
    db.execute(
        "SELECT tasks.register(%s, %s, timeout => '00:01:00', "
        "max_retries => 3, storage_time => '24:00:00')",
        (SCHEMA, table),
    )

    queries = Queries(SCHEMA, table, "tasks", logging.getLogger("test"))

    yield queries

    db.execute(
        "DELETE FROM tasks.last_notifications "
        "WHERE task_type IN (SELECT id FROM tasks.types "
        "WHERE schema_name = %s AND table_name = %s)",
        (SCHEMA, table),
    )
    db.execute("SELECT tasks.unregister(%s, %s)", (SCHEMA, table))
    db.execute(f'DROP TABLE IF EXISTS "{SCHEMA}"."{table}"')


def _insert_task(db: psycopg.Connection, table: str, payload: str) -> int:
    row = db.execute(
        f'INSERT INTO "{SCHEMA}"."{table}"(payload) VALUES (%s) RETURNING id',
        (payload,),
    ).fetchone()
    return row[0]


def _fetch_task(
    db: psycopg.Connection,
    table: str,
    task_id: int,
) -> dict:
    with db.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            f'SELECT * FROM "{SCHEMA}"."{table}" WHERE id = %s',
            (task_id,),
        )
        return cur.fetchone()


def _make_task(callback, retry_on=None) -> RetryingTask:
    return RetryingTask(
        callback=callback,
        conn_factory=lambda: psycopg.connect(CONN_INFO),
        retry_on=retry_on,
    )


def _acquire_and_run(
    db: psycopg.Connection,
    queries: Queries,
    task: RetryingTask,
) -> int:
    """Acquire the single pending task and run it, mirroring WorkerThread."""
    with psycopg.connect(CONN_INFO) as conn:
        batch = queries.acquire(conn, batch_size=10)
        assert len(batch) == 1
        task_row = batch[0]
    task.run(queries=queries, **task_row)
    return task_row["id"]


def test_create_and_execute_task_with_retrying_task(
    db: psycopg.Connection,
    task_queue: Queries,
) -> None:
    """Create a task and execute it end-to-end with RetryingTask."""
    executed: list[str] = []
    table = task_queue._table

    def callback(payload: str, **kwargs) -> None:
        executed.append(payload)

    task_id = _insert_task(db, table, "hello-world")

    _acquire_and_run(db, task_queue, _make_task(callback))

    row = _fetch_task(db, table, task_id)
    assert executed == ["hello-world"]
    assert row["finished_at"] is not None
    assert row["execution_count"] == 1
    assert row["canceled"] is None


def test_retry_reschedules_task(
    db: psycopg.Connection,
    task_queue: Queries,
) -> None:
    """A retryable error reschedules the task for a later run."""
    table = task_queue._table

    def callback(payload: str, **kwargs) -> None:
        raise ValueError(_TEMP_FAILURE)

    task_id = _insert_task(db, table, "retry-me")

    _acquire_and_run(db, task_queue, _make_task(callback, retry_on=(ValueError,)))

    row = _fetch_task(db, table, task_id)
    assert row["finished_at"] is None
    assert row["started_at"] is None
    assert row["planned_to"] is not None
    assert row["canceled"] is None


def test_unknown_error_cancels_task(
    db: psycopg.Connection,
    task_queue: Queries,
) -> None:
    """An unknown error cancels the task."""
    table = task_queue._table

    def callback(payload: str, **kwargs) -> None:
        raise RuntimeError(_UNEXPECTED_FAILURE)

    task_id = _insert_task(db, table, "cancel-me")

    _acquire_and_run(db, task_queue, _make_task(callback, retry_on=(ValueError,)))

    row = _fetch_task(db, table, task_id)
    assert row["finished_at"] is None
    assert row["canceled"] is True
