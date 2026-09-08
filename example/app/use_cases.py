from dataclasses import dataclass
from uuid import UUID

from classic.db_tools import Engine


@dataclass
class DoSomethingParams:
    payload: str | None = None
    trace_id: UUID | None = None


class DoSomething:
    _db: Engine

    def __init__(self, db: Engine) -> None:
        self._db = db

    def run(self, params: DoSomethingParams) -> None:
        print(params)
