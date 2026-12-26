import uuid

import pytest
from dotenv import load_dotenv
from psycopg import sql

from meridian.db import connect


@pytest.fixture
def empty_db():
    """A connection to a new, throwaway database. Dev data is never touched."""
    load_dotenv()
    name = f"meridian_test_{uuid.uuid4().hex}"
    with connect() as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with connect(name) as conn:
                yield conn
        finally:
            # TimescaleDB's background workers can reconnect while the database
            # is being dropped, so refuse new connections first.
            admin.execute(
                sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(
                    sql.Identifier(name)
                )
            )
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )
