from abc import ABC, abstractmethod
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

from psycopg import Connection

from .queries import Queries
from .types import Callback


class Task(ABC):
    """Base class for tasks."""

    @abstractmethod
    def run(
        self,
        queries: Queries,
        id: int,
        started_at: datetime,
        **kwargs: Any,
    ) -> None:
        """Run task. Must finish task in success case."""


class RetryingTask(Task):
    """Simple task, what will be restarted in case of exception from retry_on param."""

    def __init__(
        self,
        callback: Callback,
        conn_factory: Callable[[], Connection],
        retry_on: tuple[type[Exception], ...] | None = None,
        retry_after: float = 0.0,
        getconn_timeout: float = 0.0,
    ) -> None:
        """Instantiate task.

        Params:
        callback - callable object, which must be called.
        conn_factory - callable, what must return psycopg.Connection.
        retry_on - tuple with Exceptions classes, on which task must be restarted.
        retry_after - delay in seconds for task restart.
        """
        self._callback = callback
        self._retry_errors = retry_on or ()
        self._retry_after = retry_after
        self._conn_factory = conn_factory
        self._getconn_timeout = getconn_timeout

    def run(
        self,
        queries: Queries,
        id: int,
        started_at: datetime,
        **kwargs: Any,
    ) -> None:
        """Run task and retry it, if falied or cancel.

        Start transaction, run callable and finish task.
        If error occured, and error are subclass of any class
        in retry_on, try to reschedule task.
        If error are unknown, try to cancel task.
        """
        conn = None
        try:
            conn = self._conn_factory()
            with conn.transaction():
                self._callback(**kwargs)
                queries.finish(conn, id, started_at)
        except Exception as exc:
            if conn is None:
                raise
            with conn.transaction():
                if isinstance(exc, self._retry_errors):
                    new_schedule = (
                        datetime.now(timezone.utc) + timedelta(self._retry_after)
                    )
                    queries.retry(conn, task_id=id, scheduled_to=new_schedule)
                else:
                    queries.cancel(conn, task_id=id)
        finally:
            if conn is not None:
                conn.close()
