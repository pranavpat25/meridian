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
