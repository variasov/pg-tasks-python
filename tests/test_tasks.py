"""Unit tests for pg_tasks.tasks module."""

from datetime import datetime, timedelta, timezone

import pytest
from pg_tasks.queries import Queries
from pg_tasks.tasks import RetryingTask, Task

_BOOM = "boom"
_NO_CONN = "no conn"


class _DummyTask(Task):
    """Minimal concrete Task used to instantiate the abstract base."""

    def run(
        self,
        queries: Queries,
        id: int,
        started_at: datetime,
        **kwargs,
    ) -> None:
        """No-op implementation."""


class TestTask:
    def test_task_is_abstract(self) -> None:
        with pytest.raises(TypeError):
            Task()  # type: ignore[abstract]

    def test_run_signature(self) -> None:
        task = _DummyTask()
        assert (
            task.run(queries=None, id=1, started_at=datetime.now(timezone.utc))
            is None
        )


class TestRetryingTask:
    def _make_task(self, **kwargs):
        callback = kwargs.pop("callback", lambda **_: None)
        conn_factory = kwargs.pop("conn_factory", lambda: None)
        return RetryingTask(
            callback=callback,
            conn_factory=conn_factory,
            **kwargs,
        )

    def test_defaults(self) -> None:
        task = RetryingTask(lambda: None, lambda: None)
        assert task._retry_errors == ()
        assert task._retry_after == 0.0
        assert task._getconn_timeout == 0.0

    def test_success_finishes_task(self) -> None:
        queries = _QueriesMock()
        conn = _ConnMock()
        started_at = datetime(2026, 9, 8, tzinfo=timezone.utc)
        called = []

        task = RetryingTask(
            callback=lambda **kw: called.append(kw),
            conn_factory=lambda: conn,
        )
        task.run(queries=queries, id=42, started_at=started_at, payload="x")

        assert called == [{"payload": "x"}]
        assert queries.finished == [(conn, 42, started_at)]
        assert queries.retried == []
        assert queries.canceled == []
        assert conn.closed is True

    def test_retry_on_matching_error(self) -> None:
        queries = _QueriesMock()
        conn = _ConnMock()
        started_at = datetime(2026, 9, 8, tzinfo=timezone.utc)

        def fail(**kwargs):
            raise ValueError(_BOOM)

        task = RetryingTask(
            callback=fail,
            conn_factory=lambda: conn,
            retry_on=(ValueError,),
            retry_after=5.0,
        )
        task.run(queries=queries, id=42, started_at=started_at)

        assert queries.finished == []
        assert queries.canceled == []
        assert len(queries.retried) == 1
        task_id, scheduled_to = queries.retried[0]
        assert task_id == 42
        assert scheduled_to - datetime.now(timezone.utc) > timedelta(seconds=4.9)
        assert conn.closed is True

    def test_retry_matches_error_subclass(self) -> None:
        queries = _QueriesMock()
        conn = _ConnMock()

        def fail(**kwargs):
            raise RuntimeError(_BOOM)

        task = RetryingTask(
            callback=fail,
            conn_factory=lambda: conn,
            retry_on=(Exception,),
        )
        task.run(queries=queries, id=7, started_at=datetime.now(timezone.utc))

        assert len(queries.retried) == 1
        assert queries.canceled == []

    def test_cancel_on_unknown_error(self) -> None:
        queries = _QueriesMock()
        conn = _ConnMock()

        def fail(**kwargs):
            raise ValueError(_BOOM)

        task = RetryingTask(
            callback=fail,
            conn_factory=lambda: conn,
            retry_on=(RuntimeError,),
        )
        task.run(queries=queries, id=7, started_at=datetime.now(timezone.utc))

        assert queries.finished == []
        assert queries.retried == []
        assert queries.canceled == [7]
        assert conn.closed is True

    def test_re_raises_when_conn_factory_fails(self) -> None:
        queries = _QueriesMock()

        def fail_conn():
            raise RuntimeError(_NO_CONN)

        task = RetryingTask(
            callback=lambda **_: None,
            conn_factory=fail_conn,
        )
        with pytest.raises(RuntimeError, match="no conn"):
            task.run(queries=queries, id=1, started_at=datetime.now(timezone.utc))

        assert queries.finished == []
        assert queries.retried == []
        assert queries.canceled == []

    def test_close_conn_called_when_callback_fails(self) -> None:
        conn = _ConnMock()

        def fail(**kwargs):
            raise ValueError(_BOOM)

        task = RetryingTask(
            callback=fail,
            conn_factory=lambda: conn,
            retry_on=(RuntimeError,),
        )
        task.run(queries=_QueriesMock(), id=1, started_at=datetime.now(timezone.utc))

        assert conn.closed is True


class _ConnMock:
    """Minimal stand-in for psycopg.Connection used by RetryingTask."""

    def __init__(self) -> None:
        self.closed = False
        self.transaction_started = 0
        self.transaction_committed = 0
        self.transaction_rolled_back = 0

    def transaction(self):
        class _Tx:
            def __init__(self, conn: "_ConnMock") -> None:
                self._conn = conn
                self._entered = False

            def __enter__(self):
                self._conn.transaction_started += 1
                self._entered = True
                return self

            def __exit__(self, exc_type, exc, tb):
                if exc is None:
                    self._conn.transaction_committed += 1
                else:
                    self._conn.transaction_rolled_back += 1
                return False

        return _Tx(self)

    def close(self) -> None:
        self.closed = True


class _QueriesMock:
    """Minimal stand-in for Queries recording RetryingTask calls."""

    def __init__(self) -> None:
        self.finished: list[tuple] = []
        self.retried: list[tuple] = []
        self.canceled: list[tuple] = []

    def finish(self, conn, task_id, started_at) -> None:
        self.finished.append((conn, task_id, started_at))

    def retry(self, conn, task_id, scheduled_to=None, comment=None) -> None:
        self.retried.append((task_id, scheduled_to))

    def cancel(self, conn, task_id, planned_to=None, comment=None) -> None:
        self.canceled.append(task_id)
