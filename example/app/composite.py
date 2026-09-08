import logging

import psycopg
from classic.db_tools import Engine
from pg_tasks import Task, Worker

from . import use_cases
from .settings import Settings

logging.basicConfig(level=logging.DEBUG)


settings = Settings()

db = Engine(
    psycopg,
    lambda: psycopg.connect(
        str(settings.DB_URL),
    ),
)

do_something = use_cases.DoSomething(db=db)

worker = Worker(str(settings.DB_URL))
worker.add(Task(do_something.run))
