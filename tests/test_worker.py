"""Unit tests for pg_tasks.worker module."""

from datetime import datetime, timezone
from typing import Any

import psycopg
import pytest
from pg_tasks import worker as worker_module
from pg_tasks.tasks import Task
from pg_tasks.worker import Worker, WorkerThread


class _FakeCursor:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.row_factory = None

    def execute(self, query, params=None) -> None:
        return None

    def fetchall(self) -> list[dict[str, Any]]:
        return self.rows


class _FakeConn:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def cursor(self, row_factory=None):
        cursor = _FakeCursor(self.rows)
        cursor.row_factory = row_factory
        return cursor


class _FakePool:
    def __init__(self, acquire_result=None, acquire_error=None) -> None:
        self.acquire_result = acquire_result or []
        self.acquire_error = acquire_error
        self.stop_event = None
        self.got: list[Any] = []
        self.returned: list[Any] = []

    def getconn(self):
        if self.stop_event is not None:
            self.stop_event.set()
        if self.acquire_error is not None:
            raise self.acquire_error
        conn = _FakeConn(self.acquire_result)
        self.got.append(conn)
        return conn

    def putconn(self, conn) -> None:
        self.returned.append(conn)


class _FakeTask(Task):
    def __init__(self) -> None:
        self.runs: list[dict] = []
        self.error: Exception | None = None

    def run(
        self,
        queries,
        id: int,
        started_at: datetime,
        **kwargs,
    ) -> None:
        if self.error is not None:
            raise self.error
        self.runs.append({"id": id, "started_at": started_at, **kwargs})


class TestWorkerThread:
    def _make_thread(self, task, pool, **kwargs) -> WorkerThread:
        return WorkerThread(
            task=task,
            conn_pool=pool,
            table=kwargs.get("table", "do_something"),
            schema=kwargs.get("schema", "app"),
            ext_schema=kwargs.get("ext_schema", "tasks"),
            interval=kwargs.get("interval", 0.01),
            batch_size=kwargs.get("batch_size", 1),
        )

    def test_runs_acquired_task(self) -> None:
        task = _FakeTask()
        row = {
            "id": 1,
            "created_at": datetime(2026, 9, 8, tzinfo=timezone.utc),
            "scheduled_to": datetime(2026, 9, 8, tzinfo=timezone.utc),
            "started_at": datetime(2026, 9, 8, tzinfo=timezone.utc),
            "finished_at": None,
            "execution_count": 0,
            "comment": None,
            "payload": "hello",
        }
        pool = _FakePool(acquire_result=[row])
        thread = self._make_thread(task, pool)
        pool.stop_event = thread._need_to_stop
        thread.run()

        assert task.runs == [
            {
                "id": 1,
                "created_at": row["created_at"],
                "scheduled_to": row["scheduled_to"],
                "started_at": row["started_at"],
                "finished_at": None,
                "execution_count": 0,
                "comment": None,
                "payload": "hello",
            },
        ]
        assert len(pool.got) == 1
        assert len(pool.returned) == 1

    def test_empty_batch_waits_and_stops(self) -> None:
        task = _FakeTask()
        pool = _FakePool(acquire_result=[])
        thread = self._make_thread(task, pool)
        pool.stop_event = thread._need_to_stop
        thread.run()

        assert task.runs == []
        assert pool.returned == pool.got

    def test_operational_error_is_logged_and_continues(self) -> None:
        task = _FakeTask()
        pool = _FakePool(acquire_error=psycopg.OperationalError("timeout"))
        thread = self._make_thread(task, pool)
        pool.stop_event = thread._need_to_stop
        thread.run()

        assert task.runs == []

    def test_task_error_does_not_kill_thread(self) -> None:
        task = _FakeTask()
        task.error = ValueError("boom")
        pool = _FakePool(acquire_result=[{"id": 1, "started_at": None}])
        thread = self._make_thread(task, pool)
        pool.stop_event = thread._need_to_stop
        thread.run()

        assert task.runs == []

    def test_awake_sets_notification(self) -> None:
        thread = self._make_thread(_FakeTask(), _FakePool())
        assert not thread._notification_received.is_set()
        thread.awake()
        assert thread._notification_received.is_set()

    def test_stop_sets_both_events(self) -> None:
        thread = self._make_thread(_FakeTask(), _FakePool())
        thread.stop()
        assert thread._need_to_stop.is_set()
        assert thread._notification_received.is_set()

    def test_queries_configured_for_schema_and_table(self) -> None:
        thread = self._make_thread(
            _FakeTask(),
            _FakePool(),
            schema="tasks",
            table="do_another",
        )
        assert thread._queries._schema == "tasks"
        assert thread._queries._table == "do_another"


class _PoolFactory:
    """Records ConnectionPool constructions and yields fake instances."""

    def __init__(self) -> None:
        self.created: list[tuple] = []

    def __call__(self, conninfo, **kwargs):
        self.created.append((conninfo, kwargs))
        return _FakePool()


@pytest.fixture
def worker(monkeypatch):
    factory = _PoolFactory()
    monkeypatch.setattr(worker_module.psycopg_pool, "ConnectionPool", factory)

    def build(conn_info: str = "postgres://example") -> Worker:
        return Worker(conn_info=conn_info)

    build.factory = factory
    return build


class TestWorker:
    def test_requires_conn_info(self) -> None:
        with pytest.raises(ValueError, match="conn_info or pool must be provided"):
            Worker()

    def test_creates_pool_with_autocommit(self, worker) -> None:
        worker()
        assert len(worker.factory.created) == 1
        assert isinstance(worker.factory.created[0][0], str)
        assert worker.factory.created[0][1]["kwargs"] == {"autocommit": True}

    def test_pool_size_defaults(self, worker) -> None:
        worker()
        kwargs = worker.factory.created[0][1]
        assert kwargs["min_size"] == 4
        assert kwargs["max_size"] is None

    def test_pool_size_passed_to_pool(self, monkeypatch) -> None:
        factory = _PoolFactory()
        monkeypatch.setattr(worker_module.psycopg_pool, "ConnectionPool", factory)

        Worker("postgres://example", pool_min_size=2, pool_max_size=101)

        kwargs = factory.created[0][1]
        assert kwargs["min_size"] == 2
        assert kwargs["max_size"] == 101

    def test_add_registers_threads(self, worker) -> None:
        instance = worker()
        task = _FakeTask()

        instance.add("app", "do_something", task, threads_num=2)

        assert "app.do_something" in instance._registry
        assert len(instance._registry["app.do_something"]) == 2

    def test_add_requires_table(self, worker) -> None:
        instance = worker()
        with pytest.raises(ValueError, match="table must be provided"):
            instance.add("app", "", _FakeTask())

    def test_add_same_schema_table_is_idempotent(self, worker) -> None:
        instance = worker()
        task = _FakeTask()

        instance.add("app", "do_something", task)
        instance.add("app", "do_something", _FakeTask())

        assert len(instance._registry["app.do_something"]) == 1

    def test_remove_stops_threads(self, worker) -> None:
        instance = worker()
        task = _FakeTask()
        instance.add("app", "do_something", task)

        instance.remove("app", "do_something")

        assert "app.do_something" not in instance._registry

    def test_remove_unknown_is_noop(self, worker) -> None:
        instance = worker()
        instance.remove("app", "missing")

    def test_stop_sets_event(self, worker) -> None:
        instance = worker()
        instance.stop()
        assert instance._need_to_stop.is_set()

    def test_close_conn_with_no_connection(self, worker) -> None:
        instance = worker()
        instance._close_conn()
        assert instance._conn is None
        assert instance._notifies is None

    def test_loop_without_connection_returns(self, worker) -> None:
        instance = worker()
        instance._conn_pool = _FakePool(
            acquire_error=psycopg.OperationalError("nope"),
        )
        instance._loop()
        assert instance._notifies is None
        assert instance._conn is None
