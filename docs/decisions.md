# Decisions

## 1. Use the `timescaledb-ha` image for PostgreSQL
- **Decision:** run `timescale/timescaledb-ha`, pinned to an exact version.
- **Reason:** it includes both TimescaleDB and PostGIS and has an arm64 build, so we maintain no Dockerfile.
- **Trade-off:** it is a large image (about 860 MB to download) with tools we do not use.

## 2. Redpanda with two listeners
- **Decision:** one dev-mode Redpanda broker, with `redpanda:9092` for containers and `localhost:19092` for the host.
- **Reason:** a Kafka client reconnects to the address the broker advertises, and `localhost` means something different inside a container. Redpanda needs no JVM or separate coordinator.
- **Trade-off:** one broker means no replication, and dev mode relaxes durability (it does not force every write to disk). A machine crash could lose acknowledged messages, so this must be revisited before measuring the "no event lost" goal.

## 3. The health check does real work
- **Decision:** `scripts/healthcheck.py` runs a query per extension and sends a message through a temporary topic.
- **Reason:** an open port does not prove that extensions are installed or that a client can write and read.
- **Trade-off:** it is slower than a port check and creates a topic each run, so Docker's own frequent checks stay light (`pg_isready`, `rpk cluster health`).

## 4. Null readings are allowed; only impossible values are rejected
- **Decision:** identity, time and mapping fields are required. Sensor readings may be null, and `lat`/`lon` must be both present or both null.
- **Reason:** a vehicle with no GPS fix, or an OEM that lacks a field, still produces a usable event. Unlikely values are kept so anomaly rules can flag them.
- **Trade-off:** every later consumer must handle nulls, and ranges are checked only in the model, so a direct SQL insert bypasses them.

## 5. Primary key `(idempotency_key, ts)` on a hypertable
- **Decision:** partition `canonical_events` on `ts` and use `(idempotency_key, ts)` as the primary key.
- **Reason:** TimescaleDB requires the partition column in every unique index. The key is built from the device timestamp, so the same event always has the same `ts`.
- **Trade-off:** if a corrected mapping parses the same raw timestamp differently, a replay would create a second row. This must be handled when replay is built (Milestone 3).

## 6. Plain SQL migrations with a small runner
- **Decision:** numbered SQL files applied by `meridian/migrate.py`, recorded in `schema_migrations`.
- **Reason:** the whole mechanism is short enough to explain and needs no SQLAlchemy. Alembic is the usual alternative.
- **Trade-off:** no automatic downgrades, no protection against two runners at once, and it is run by hand until the first app container exists.

## 7. A seeded simulator with hand-written routes
- **Decision:** `simulators/voltra.py` moves vehicles along fixed waypoint loops, each vehicle with its own seeded random generator, and prints JSON lines.
- **Reason:** repeatable output makes tests and debugging reliable, and it needs no routing service or new library. Speed, distance, odometer and battery stay consistent with each other.
- **Trade-off:** routes are straight lines rather than roads, and there is no fault injection or HTTP sending yet.

## 8. Ingest stores raw lines and acknowledges after the broker confirms
- **Decision:** `POST /v1/ingest/{oem}` stores each line's exact bytes in `raw.events` with `oem` and `received_at` headers, and returns 202 only after every line is confirmed. Otherwise it returns 503.
- **Reason:** no parsing means no payload can be rejected for its format, and a 202 means the broker has the data.
- **Trade-off:** each request waits on the broker, a retried batch is stored twice in the raw topic, and messages have no key, so per-vehicle order is not guaranteed. In dev mode, confirmed does not mean written to disk.

## 9. The normalizer builds the idempotency key
- **Decision:** ingest does not compute the key; `SPEC.md` is updated to say so.
- **Reason:** vehicle ID, time and sequence can only be read by knowing the format, and unknown formats have none.
- **Trade-off:** duplicates travel through the raw stream and are removed at storage.

## 10. The raw topic keeps data forever
- **Decision:** ingest creates `raw.events` (3 partitions) with time and size retention turned off.
- **Reason:** raw events are never deleted, and Redpanda's default removes them after 7 days.
- **Trade-off:** disk use grows without limit, and `docker compose down -v` still deletes everything.
