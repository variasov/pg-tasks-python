import logging
from datetime import datetime, timedelta, timezone
from typing import cast

import psycopg.rows
from psycopg.sql import SQL, Identifier

from .types import TaskFields


class Queries:
    """Containes queries templates and methods for task control."""

    logger: logging.Logger

    _schema: str
    _table: str

    def __init__(
        self,
        schema: str,
        table: str,
        ext_schema: str,
        logger: logging.Logger,
    ) -> None:
        """Compiling queries at start."""
        ext_schema_ = Identifier(ext_schema)

        self._acquire_query = SQL("SELECT * FROM {}.{}(%s)").format(
            ext_schema_,
            Identifier(f"acquire_{schema}_{table}"),
        ).as_bytes()

        self._finish_query = SQL("SELECT * FROM {}.{}(%s, %s, %s)").format(
            ext_schema_,
            Identifier(f"finish_{schema}_{table}"),
        ).as_bytes()

        self._retry_query = SQL("SELECT * FROM {}.{}(%s, %s, %s)").format(
            ext_schema_,
            Identifier(f"retry_{schema}_{table}"),
        ).as_bytes()

        self._cancel_query = SQL("SELECT * FROM {}.{}(%s, %s, %s)").format(
            ext_schema_,
            Identifier(f"cancel_{schema}_{table}"),
        ).as_bytes()

        self._reset_query = SQL("SELECT * FROM {}.{}(%s)").format(
            ext_schema_,
            Identifier(f"reset_{schema}_{table}"),
        ).as_bytes()

        self._clean_query = SQL("SELECT * FROM {}.{}(%s)").format(
            ext_schema_,
            Identifier(f"clean_{schema}_{table}"),
        ).as_bytes()

        self.logger = logger or logging.getLogger(
            self.__class__.__qualname__,
        )
        self._schema = schema
        self._table = table

    def acquire(
        self,
        conn: psycopg.Connection,
        batch_size: int,
    ) -> list[TaskFields]:
        """Acquire batch of tasks with size 'batch_size' from DB.

        Batch must be finished before task timeout, else another workers
        can acquire not finished tasks, and result's may be doubled.
        """
        cursor = conn.cursor(row_factory=psycopg.rows.dict_row)
        cursor.execute(self._acquire_query, (batch_size, ))
        return cast("list[TaskFields]", cursor.fetchall())

    def finish(
        self,
        conn: psycopg.Connection,
        task_id: int,
        started_at: datetime,
        comment: str | None = None,
    ) -> None:
        """Mark task as finished.

        started_at is mandatory. Worker will mark task as finished only if
        task's created_at in db is equal to started_at from worker.
        """
        conn.execute(self._finish_query, (task_id, started_at, comment))
        self.logger.info(
            "Task %s.%s with id=#%s are finished",
            self._schema, self._table, task_id,
        )

    def retry(
        self,
        conn: psycopg.Connection,
        task_id: int,
        scheduled_to: datetime | timedelta | None = None,
        comment: str | None= None,
    ) -> None:
        """Schedule task for retry.

        If scheduled_to present, new execution will start after the time
        in scheduled_to, if not, some worker can execute it immediately.
        """
        if isinstance(scheduled_to, timedelta):
            scheduled_to = datetime.now(timezone.utc) + scheduled_to

        conn.execute(self._retry_query, (task_id, scheduled_to, comment))
        self.logger.info(
            "Task %s.%s with id=#%s scheduled to retry",
            self._schema, self._table, task_id,
        )

    def cancel(
        self,
        conn: psycopg.Connection,
        task_id: int,
        planned_to: datetime | None = None,
        comment: str | None = None,
    ) -> None:
        """Cancel task in DB. Another worker can't acquire task anymore."""
        conn.execute(self._cancel_query, (task_id, planned_to, comment))
        self.logger.info(
            "Task %s.%s wih id=#%s was canceled",
            self._schema, self._table, task_id,
        )

    def reset(self, conn: psycopg.Connection, task_id: int) -> None:
        """Reset task state in DB for new execution."""
        conn.execute(self._reset_query, (task_id, ))
        self.logger.info(
            "Task %s.%s with id=#%s has been reset",
            self._schema, self._table, task_id,
        )

    def clean(self, conn: psycopg.Connection, finished_before: datetime) -> int:
        """Purge tasks, finished before finished_before parameter."""
        result = conn.execute(self._clean_query, (finished_before, )).rowcount
        self.logger.info(
            "Task queue %s.%s was cleaned",
            self._schema, self._table,
        )
        return result
