"""Reconstruct trips from stored GPS points, on demand.

A trip is a run of moving points with no gap longer than five minutes. Being
computed from history, it includes late and replayed events automatically.
"""

from datetime import datetime

import psycopg
from psycopg.rows import dict_row

TRIP_GAP = "5 minutes"
MOVING_KMH = 1

TRIPS = """
WITH moving AS (
    SELECT ts, lat, lon,
           ST_SetSRID(ST_MakePoint(lon, lat), 4326)::geography AS point
    FROM canonical_events
    WHERE oem = %(oem)s AND vehicle_id = %(vehicle_id)s AND ts >= %(since)s
      AND lat IS NOT NULL AND speed_kmh > %(moving)s AND ignition_on IS NOT FALSE
),
marked AS (  -- 1 where a new trip starts
    SELECT *, CASE WHEN ts - lag(ts) OVER (ORDER BY ts) <= %(gap)s::interval
                   THEN 0 ELSE 1 END AS starts
    FROM moving
),
numbered AS (SELECT *, sum(starts) OVER (ORDER BY ts) AS trip FROM marked),
steps AS (
    SELECT *, ST_Distance(point, lag(point) OVER (PARTITION BY trip ORDER BY ts))
              AS metres
    FROM numbered
)
SELECT min(ts) AS start, max(ts) AS "end",
       coalesce(sum(metres), 0) / 1000 AS distance_km,
       extract(epoch FROM max(ts) - min(ts))::int AS duration_seconds,
       (array_agg(lat ORDER BY ts))[1] AS start_lat,
       (array_agg(lon ORDER BY ts))[1] AS start_lon,
       (array_agg(lat ORDER BY ts DESC))[1] AS end_lat,
       (array_agg(lon ORDER BY ts DESC))[1] AS end_lon
FROM steps
GROUP BY trip
HAVING count(*) > 1
ORDER BY start DESC
"""


def trips(conn: psycopg.Connection, oem: str, vehicle_id: str, since: datetime):
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(
            TRIPS,
            {"oem": oem, "vehicle_id": vehicle_id, "since": since,
             "gap": TRIP_GAP, "moving": MOVING_KMH},
        ).fetchall()
