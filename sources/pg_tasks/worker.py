import logging
import threading
from collections.abc import Generator

import psycopg
import psycopg_pool
from frozendict import frozendict
from psycopg.rows import TupleRow

from .queries import Queries
from .tasks import Task

_CONN_INFO_REQUIRED = "conn_info or pool must be provided"
_TABLE_REQUIRED = "table must be provided"


class WorkerThread(threading.Thread):
    """Thread for one task type."""

    _task: Task
    _pool: psycopg_pool.ConnectionPool
    _logger: logging.Logger
    _notification_received: threading.Event
    _need_to_stop: threading.Event

    def __init__(  # noqa: PLR0913, PLR0917
        self,
        task: Task,
        conn_pool: psycopg_pool.ConnectionPool,
        table: str,
        schema: str,
        ext_schema: str,
        interval: float,
        batch_size: int,
    ) -> None:
        super().__init__()
        self._task = task
        self._conn_pool = conn_pool
        self._logger = logging.getLogger(f"pgtasks.{schema}.{table}")
        self._schema = schema
        self._table = table
        self._queries = Queries(schema, table, ext_schema, self._logger)
        self._need_to_stop = threading.Event()
        self._notification_received = threading.Event()
        self._interval = interval
        self._batch_size = batch_size

    def awake(self) -> None:
        """Send signal for unlock loop."""
        self._notification_received.set()

    def run(self) -> None:
        """Worker loop.

        Runs infinte loop. Blocks until method .stop() are called.
        Acquire batch of tasks, runs whem sequentially.
        If batch are empty, wait for self.interval seconds or notify from Worker.
        """
        while not self._need_to_stop.is_set():
            conn = None
            try:
                conn = self._conn_pool.getconn()
                tasks = self._queries.acquire(
                    conn, self._batch_size,
                )
            except psycopg.OperationalError:
                self._logger.warning("Timeout while connecting with DB")
                continue
            finally:
                if conn is not None:
                    self._conn_pool.putconn(conn)

            if not tasks:
                self._logger.debug(
                    "No %s in queue, waiting %s secs",
                    self._task,
                    self._interval,
                )
                if self._notification_received.wait(self._interval):
                    self._notification_received.clear()
                continue

            self._logger.debug(
                "Received %s %s from queue",
                len(tasks),
                self._task,
            )
            for task in tasks:
                try:
                    self._task.run(queries=self._queries, **task)
                except Exception:
                    self._logger.exception(
                        "%s #%s failed",
                        self._task,
                        task["id"],
                    )

                if self._need_to_stop.is_set():
                    break

    def stop(self) -> None:
        """Send signal to stop thread.

        Does not stop immediatly, only set threading.Event.
        """
        self._need_to_stop.set()
        self._notification_received.set()


class Worker:
    """Manages tasks and threads.

    Contains registry with tasks and registry with threads.
    Start one or many thread per one task type.
    """

    heartbeat_interval: float  # In seconds

    _conn_pool: psycopg_pool.ConnectionPool[psycopg.Connection[TupleRow]]
    _conn: psycopg.Connection | None
    _notifies: Generator[psycopg.Notify, None, None] | None
    _registry: frozendict[str, list[WorkerThread]]
    _registry_lock: threading.RLock
    _logger: logging.Logger
    _need_to_stop: threading.Event
    _running: bool

    def __init__(
        self,
        conn_info: str | None = None,
        heartbeat_interval: float = 60.0,
        logger: logging.Logger | None = None,
        *,
        pool_min_size: int = 2,
        pool_max_size: int = 2,
    ) -> None:
        """Create worker.

        pool_min_size, pool_max_size - size of the connection pool shared by
        all worker threads and the listener. The listener holds one connection
        permanently, so for N worker threads pool_max_size should be N + 1
        to avoid waiting for connections.
        """
        self._logger = logger or logging.getLogger("pg_tasks.worker")

        if conn_info is not None:
            self._conn_pool = psycopg_pool.ConnectionPool(
                conn_info,
                connection_class=psycopg.Connection[TupleRow],
                kwargs={"autocommit": True},
                min_size=pool_min_size,
                max_size=pool_max_size,
            )
        else:
            raise ValueError(_CONN_INFO_REQUIRED)

        self._conn = None
        self._notifies = None

        self.heartbeat_interval = heartbeat_interval

        self._registry = frozendict()
        self._registry_lock = threading.RLock()

        self._need_to_stop = threading.Event()
        self._running = False

    def add(  # noqa: PLR0913
        self,
        schema: str,
        table: str,
        task: Task,
        *,
        threads_num: int = 1,
        interval: float = 30.0,
        batch_size: int = 1,
    ) -> None:
        """Add task to worker. Start threads_num worker threads."""
        if not table:
            raise ValueError(_TABLE_REQUIRED)

        schema_table = f"{schema}.{table}"

        with self._registry_lock:
            if schema_table in self._registry:
                return

            threads = [
                WorkerThread(
                    task=task,
                    conn_pool=self._conn_pool,
                    table=table,
                    schema=schema,
                    ext_schema="tasks",  # pgtasks are not transferrable right now
                    interval=interval,
                    batch_size=batch_size,
                )
                for _ in range(threads_num)
            ]
            self._registry |= {schema_table: threads}

        if self._running:
            for thread in threads:
                thread.start()

    def remove(
        self,
        schema: str = "tasks",
        table: str = "",
    ) -> None:
        """Remove task, stop worker threads."""
        schema_table = f"{schema}.{table}"

        with self._registry_lock:
            try:
                threads = self._registry[schema_table]
            except KeyError:
                return

            self._registry = frozendict({
                key: value
                for key, value in self._registry.items()
                if key != schema_table
            })

        for thread in threads:
            thread.stop()

    def run(self) -> None:
        """Start worker. Blocks forever."""
        self._running = True

        with self._registry_lock:
            for threads in self._registry.values():
                for thread in threads:
                    thread.start()

        try:
            while not self._need_to_stop.is_set():
                self._loop()
        except KeyboardInterrupt:
            self._close_conn()
            self._stop_threads()

    # Alias
    __call__ = run

    def stop(self) -> None:
        """Send signal to stop."""
        self._need_to_stop.set()

    def _loop(self) -> None:
        if not self._ensure_connect():
            return

        if self._notifies is None:
            self._renew_notifies()
        if self._notifies is None:
            return

        try:
            notify = next(self._notifies)
            self._logger.debug("Notify received - %s", notify.payload)

            for thread in self._registry.get(notify.payload, []):
                thread.awake()

        except StopIteration:
            self._logger.debug("Timeout while receiving notification")

            if self._ping():
                self._renew_notifies()

        except psycopg.DatabaseError:
            self._close_conn()

    def _ensure_connect(self) -> bool:
        if self._conn is not None:
            return True

        try:
            self._conn = self._conn_pool.getconn()
            self._conn.execute("LISTEN pg_tasks")
            self._logger.info("Listener connection established")
            self._renew_notifies()

        except psycopg.DatabaseError:
            self._logger.warning("Cannot connect to database for notifications")
            self._close_conn()
            return False

        return True

    def _renew_notifies(self) -> None:
        if self._conn is None:
            return
        self._notifies = self._conn.notifies(timeout=self.heartbeat_interval)
        self._logger.debug("New notifies generator created")

    def _ping(self) -> bool:
        if self._conn is None:
            return False
        try:
            self._conn.execute("SELECT 1")
            self._logger.debug("Listener connection ping successful")
        except psycopg.DatabaseError:
            self._logger.debug("Listener connection ping failed")
            self._close_conn()
        else:
            return True
        return False

    def _close_conn(self) -> None:
        if self._notifies is not None:
            self._notifies.close()
            self._notifies = None

        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._logger.debug("Listener connection closed")

    def _stop_threads(self) -> None:
        with self._registry_lock:
            for threads in self._registry.values():
                for thread in threads:
                    thread.stop()
