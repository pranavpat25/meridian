"""Time the trip query with and without an index on (oem, vehicle_id, ts).

Run against a throwaway copy of the stack:
    scripts/isolated.sh .venv/bin/python -m load.query_tuning

It works in its own database, "tuning", seeded with generated rows.
"""

import statistics
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

from meridian.db import connect
from meridian.migrate import migrate
from meridian.trips import TRIPS, TRIP_GAP, MOVING_KMH

ROWS = 2_000_000
VEHICLES = 500
RUNS = 7
INDEX = "canonical_events_vehicle"

SEED = """
INSERT INTO canonical_events (event_id, idempotency_key, oem, vehicle_id, ts,
    lat, lon, speed_kmh, ignition_on, mapping_version, received_at)
SELECT gen_random_uuid(), 'seed-' || n, 'voltra', 'V' || (n %% %(vehicles)s),
       now() - interval '7 days' * (n::float8 / %(rows)s),
       12.9 + random() / 10, 77.5 + random() / 10, random() * 60, true, 1, now()
FROM generate_series(1, %(rows)s) AS n
"""


def explain(conn, params) -> tuple[float, str]:
    """Median execution time in ms over several runs, and one plan."""
    times = []
    for _ in range(RUNS):
        [[result]] = conn.execute(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + TRIPS, params
        ).fetchall()
        times.append(result[0]["Execution Time"])
    plan = conn.execute("EXPLAIN (ANALYZE, COSTS OFF) " + TRIPS, params).fetchall()
    return statistics.median(times), "\n".join(row[0] for row in plan)


def main() -> None:
    load_dotenv()
    with connect() as admin:
        exists = admin.execute(
            "SELECT 1 FROM pg_database WHERE datname = 'tuning'"
        ).fetchone()
        if not exists:
            admin.execute("CREATE DATABASE tuning")
    with connect("tuning") as conn:
        migrate(conn)
        if not conn.execute("SELECT 1 FROM canonical_events LIMIT 1").fetchone():
            conn.execute(SEED, {"rows": ROWS, "vehicles": VEHICLES})
        conn.execute(f"DROP INDEX IF EXISTS {INDEX}")
        conn.execute("ANALYZE canonical_events")
        params = {
            "oem": "voltra", "vehicle_id": "V7", "gap": TRIP_GAP, "moving": MOVING_KMH,
            "since": datetime.now(timezone.utc) - timedelta(hours=24),
        }
        before, plan_before = explain(conn, params)
        conn.execute(
            f"CREATE INDEX {INDEX} ON canonical_events (oem, vehicle_id, ts DESC)"
        )
        conn.execute("ANALYZE canonical_events")
        after, plan_after = explain(conn, params)
        rows = conn.execute("SELECT count(*) FROM canonical_events").fetchone()[0]
    print(f"rows: {rows}, vehicles: {VEHICLES}, last 24 h of one vehicle")
    print(f"median of {RUNS} runs without index: {before:.1f} ms")
    print(f"median of {RUNS} runs with index:    {after:.1f} ms")
    print("\n--- plan without index ---\n" + plan_before)
    print("\n--- plan with index ---\n" + plan_after)


if __name__ == "__main__":
    main()
