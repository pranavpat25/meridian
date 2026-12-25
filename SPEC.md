# Meridian: Multi-OEM Vehicle Data Platform

## One-line pitch
Meridian translates telemetry from different car makers (OEMs) into one canonical event stream, shows the fleet live on a map, and uses an AI agent to onboard unknown data formats safely, with a human approving every new mapping.

## Problem
Every OEM sends vehicle data in its own shape: different field names, units, nesting and timestamp formats. A fleet company that uses three brands of vehicles needs three integrations. Meridian is the single layer that makes all of them look the same.

## Core features

### 1. Ingestion
- HTTP ingest endpoint (FastAPI) that accepts raw OEM payloads in batches.
- Every raw payload is written to the stream first, then acknowledged. Nothing is processed in the request path.
- Each payload gets an idempotency key (OEM + vehicle ID + device timestamp + sequence), so a retry never creates a duplicate. The normalizer builds it, because reading those fields depends on the format. A retried batch can appear twice in the raw stream but is stored once.

### 2. Normalization
- Normalizer workers read raw events from the stream and convert them to the canonical event.
- One adapter per OEM format, driven by a versioned mapping stored in the database (not hard-coded).
- Unit conversion (mph to km/h, Fahrenheit to Celsius, gallons to litres), timestamp parsing to UTC, and validation.

### 3. Quarantine: unknown formats are parked, never dropped
- If no mapping matches a payload, it goes to a quarantine table with the reason.
- Quarantined events are replayed automatically after a mapping is approved.

### 4. AI-assisted mapping agent
- For a quarantined format, an LLM proposes a field mapping from the sample payloads to the canonical schema.
- The proposal is tested automatically on the samples (do values parse, are units sensible, are ranges valid).
- A person reviews the proposal and the test results in the dashboard and approves or rejects it.
- Accuracy is measured on a labelled evaluation set of formats and compared with a simple name-matching baseline.

### 5. Live fleet map and geospatial features
- Dashboard with a live map of vehicles (React + Leaflet), updated over WebSocket.
- Trip reconstruction from GPS points (start, end, distance, duration).
- Geofences: alert when a vehicle enters or leaves a zone (PostGIS).

### 6. Anomaly flags
- Rule-based checks on the canonical stream: impossible speed jumps, sudden fuel drops, GPS teleports, stale devices.
- Flags appear on the map and in an alerts list.

## Canonical event (v1)
| Field | Type | Notes |
|---|---|---|
| event_id | UUID | assigned by Meridian |
| idempotency_key | text | unique |
| oem | text | e.g. "voltra", "kestrel", "ironhide" |
| vehicle_id | text | |
| ts | timestamptz | device time, UTC |
| lat, lon | double | WGS84 |
| speed_kmh | real | |
| heading_deg | real | 0 to 360 |
| odometer_km | double | |
| fuel_pct | real | null for EVs |
| battery_pct | real | null for fuel vehicles |
| engine_temp_c | real | |
| ignition_on | boolean | |
| mapping_version | int | which mapping produced it |
| received_at | timestamptz | server time |

## OEM simulators (fictional brands, generated data)
- **Voltra**: nested JSON, metric units, ISO timestamps, EV fields.
- **Kestrel**: flat JSON, imperial units (mph, Fahrenheit, gallons), epoch milliseconds.
- **Ironhide**: CSV lines, abbreviated field names, local time with offset.
- **Mystery formats**: extra formats with no mapping, used to test quarantine and the agent.
- Simulators drive vehicles along realistic routes and can inject faults (duplicates, out-of-order events, bad values).

## Architecture
```
OEM simulators -> Ingest API -> stream (raw) -> Normalizer workers -> stream (canonical) -> Writer -> PostgreSQL (TimescaleDB + PostGIS)
                                                    |                                                  |
                                               Quarantine <- Mapping agent (LLM) <- human approval   API + WebSocket -> Dashboard (map, alerts, mappings)
```

## Tech stack
- Python 3.12, FastAPI, Pydantic
- Redpanda (Kafka-compatible) for the event stream
- PostgreSQL 16 with TimescaleDB and PostGIS
- React + Vite + Leaflet for the dashboard
- An LLM API for the mapping agent
- Docker Compose for local runs
- pytest, GitHub Actions CI
- k6 or Locust for load tests

## Reliability goals (to be measured, not assumed)
- No event lost and no event stored twice, including when workers are killed mid-load.
- Ingest-to-dashboard latency measured at p50, p95 and p99.
- Sustained events per second measured on the developer's laptop, with the machine stated.

## Milestones (no fixed dates)
1. **Skeleton**: repo, Docker Compose, canonical schema, one simulator (Voltra), ingest, one normalizer, storage, tests, CI. One event flows end to end.
2. **More OEMs**: Kestrel and Ironhide adapters, database-driven mappings, unit conversion, validation.
3. **Quarantine and agent**: quarantine table, replay, LLM mapping agent, evaluation set and baseline comparison, approval screen.
4. **Map and geo**: live map over WebSocket, trips, geofences, anomaly flags.
5. **Proof**: idempotency and chaos tests, load tests, query tuning, README with architecture diagram, benchmark table and demo GIF.

## Out of scope for v1
- Real OEM integrations or real vehicle data.
- Kubernetes, Helm, Terraform (possible later).
- User accounts and multi-tenancy.
