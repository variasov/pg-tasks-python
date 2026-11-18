"""Unit tests for pg_tasks.queries module."""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest
from pg_tasks.queries import Queries


class _Cursor:
    """Minimal stand-in for psycopg cursor."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows or []
        self.executed: list[tuple[Any, ...]] = []

    def execute(self, query: Any, params: Any = None) -> None:
        self.executed.append((query, params))

    def fetchall(self) -> list[dict[str, Any]]:
        return self.rows


class _Connection:
    """Minimal stand-in for psycopg.Connection."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows or []
        self.executed: list[tuple[Any, ...]] = []
        self._rowcount = 0
        self.cursors: list[_Cursor] = []

    def cursor(self, row_factory=None):
        cursor = _Cursor(self._rows)
        cursor.row_factory = row_factory
        self.cursors.append(cursor)
        return cursor

    def execute(self, query: Any, params: Any = None):
        self.executed.append((query, params))
        return _Result(self._rowcount)


class _Result:
    def __init__(self, rowcount: int) -> None:
        self.rowcount = rowcount


@pytest.fixture
def queries() -> Queries:
    return Queries(
        schema="app",
        table="do_something",
        ext_schema="tasks",
        logger=logging.getLogger("test"),
    )


class TestQueriesInit:
    def test_compiles_queries(self, queries: Queries) -> None:
        assert (
            queries._acquire_query
            == b'SELECT * FROM "tasks"."acquire_app_do_something"(%s)'
        )
        assert (
            queries._finish_query
            == b'SELECT * FROM "tasks"."finish_app_do_something"(%s, %s, %s)'
        )
        assert (
            queries._retry_query
            == b'SELECT * FROM "tasks"."retry_app_do_something"(%s, %s, %s)'
        )
        assert (
            queries._cancel_query
            == b'SELECT * FROM "tasks"."cancel_app_do_something"(%s, %s, %s)'
        )
        assert (
            queries._reset_query
            == b'SELECT * FROM "tasks"."reset_app_do_something"(%s)'
        )
        assert (
            queries._clean_query
            == b'SELECT * FROM "tasks"."clean_app_do_something"(%s)'
        )

    def test_default_logger(self) -> None:
        queries = Queries("s", "t", "tasks", logger=None)  # type: ignore[arg-type]
        assert queries.logger.name == Queries.__qualname__

    def test_quotes_schema_and_table(self) -> None:
        queries = Queries('wei"rd', "ta'ble", "tasks", logging.getLogger("x"))
        assert b'wei""rd' in queries._acquire_query
        assert b"ta'ble" in queries._acquire_query


class TestAcquire:
    def test_acquire_returns_rows(self, queries: Queries) -> None:
        rows: list[dict[str, Any]] = [
            {
                "id": 1,
                "created_at": datetime(2026, 9, 8, tzinfo=timezone.utc),
                "scheduled_to": datetime(2026, 9, 8, tzinfo=timezone.utc),
                "started_at": datetime(2026, 9, 8, tzinfo=timezone.utc),
                "finished_at": None,
                "execution_count": 0,
                "comment": None,
            },
        ]
        conn = _Connection(rows)
        result = queries.acquire(conn, batch_size=10)

        assert result == rows
        assert conn._rows == rows

    def test_acquire_passes_batch_size(self, queries: Queries) -> None:
        conn = _Connection()
        queries.acquire(conn, batch_size=3)
        assert conn.cursors[0].executed == [
            (queries._acquire_query, (3,)),
        ]
        assert conn.cursors[0].row_factory is psycopg.rows.dict_row


class TestFinish:
    def test_finish_executes_query(self, queries: Queries) -> None:
        conn = _Connection()
        started_at = datetime(2026, 9, 8, tzinfo=timezone.utc)

        queries.finish(conn, task_id=42, started_at=started_at, comment="done")

        assert conn.executed == [
            (
                b'SELECT * FROM "tasks"."finish_app_do_something"(%s, %s, %s)',
                (42, started_at, "done"),
            ),
        ]


class TestRetry:
    def test_retry_with_datetime(self, queries: Queries) -> None:
        conn = _Connection()
        scheduled = datetime(2026, 9, 9, tzinfo=timezone.utc)

        queries.retry(conn, task_id=7, scheduled_to=scheduled, comment="later")

        assert conn.executed == [
            (
                b'SELECT * FROM "tasks"."retry_app_do_something"(%s, %s, %s)',
                (7, scheduled, "later"),
            ),
        ]

    def test_retry_with_timedelta(self, queries: Queries) -> None:
        conn = _Connection()
        before = datetime.now(timezone.utc)

        queries.retry(conn, task_id=7, scheduled_to=timedelta(seconds=30))

        (task_id, scheduled_to, comment) = conn.executed[0][1]
        assert task_id == 7
        assert comment is None
        assert scheduled_to - before > timedelta(seconds=29)


class TestCancel:
    def test_cancel_executes_query(self, queries: Queries) -> None:
        conn = _Connection()
        planned = datetime(2026, 9, 9, tzinfo=timezone.utc)

        queries.cancel(conn, task_id=7, planned_to=planned, comment="nope")

        assert conn.executed == [
            (
                b'SELECT * FROM "tasks"."cancel_app_do_something"(%s, %s, %s)',
                (7, planned, "nope"),
            ),
        ]


class TestReset:
    def test_reset_executes_query(self, queries: Queries) -> None:
        conn = _Connection()
        queries.reset(conn, task_id=7)

        assert conn.executed == [
            (
                b'SELECT * FROM "tasks"."reset_app_do_something"(%s)',
                (7,),
            ),
        ]


class TestClean:
    def test_clean_returns_rowcount(self, queries: Queries) -> None:
        conn = _Connection()
        conn._rowcount = 3
        finished_before = datetime(2026, 9, 1, tzinfo=timezone.utc)

        result = queries.clean(conn, finished_before)

        assert result == 3
        assert conn.executed == [
            (
                b'SELECT * FROM "tasks"."clean_app_do_something"(%s)',
                (finished_before,),
            ),
        ]
