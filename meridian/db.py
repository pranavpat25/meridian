"""One place that knows how to connect to PostgreSQL."""

import os

import psycopg


def connect(dbname: str | None = None) -> psycopg.Connection:
    """Connect using the POSTGRES_* variables.

    Autocommit is on, so a transaction exists only where code opens one with
    conn.transaction().
    """
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=dbname or os.environ["POSTGRES_DB"],
        connect_timeout=10,
        autocommit=True,
    )
