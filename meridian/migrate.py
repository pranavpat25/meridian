"""Apply the SQL files in db/migrations/ that have not been applied yet.

Run from the repo root: .venv/bin/python -m meridian.migrate
Applied files are never edited; a schema change is a new file.
"""

from pathlib import Path

import psycopg
from dotenv import load_dotenv

from meridian.db import connect
from meridian.mappings import seed_mappings

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "db" / "migrations"


def migrate(conn: psycopg.Connection, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply pending files in name order and return their names."""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
    )
    done = {row[0] for row in conn.execute("SELECT name FROM schema_migrations")}

    applied = []
    for path in sorted(directory.glob("*.sql")):
        if path.name in done:
            continue
        # The change and its record commit together, or neither does.
        with conn.transaction():
            conn.execute(path.read_text())
            conn.execute(
                "INSERT INTO schema_migrations (name) VALUES (%s)", (path.name,)
            )
        applied.append(path.name)
    return applied


def main() -> None:
    load_dotenv()
    with connect() as conn:
        applied = migrate(conn)
        seeded = seed_mappings(conn)
    for name in applied:
        print(f"applied {name}")
    if not applied:
        print("nothing to apply")
    if seeded:
        print(f"added {seeded} mapping(s)")


if __name__ == "__main__":
    main()
