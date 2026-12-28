# Walkthrough: following one event through Meridian

Read this top to bottom. Each step says what happens, why, and which files do it.

## Three ideas used everywhere
- **A topic** is an append-only log in Redpanda. Programs add messages to the end; readers remember how far they have read (the **offset**). Each topic here has three **partitions** (three logs side by side), and order holds only within one.
- **At least once:** a worker saves its offset only *after* its output is safely stored. If it dies in between, it reads the same messages again. Nothing is lost, but things can repeat.
- **Idempotent writes:** because things repeat, every write is built so that doing it twice changes nothing.

Loss is prevented by the second idea, duplicates by the third.

## 0. Starting up
`docker compose up` starts PostgreSQL, Redpanda and our services. A one-shot `migrate` service applies the numbered SQL files and loads the shipped mappings. Workers wait for it.
Files: `docker-compose.yml`, `Dockerfile`, `meridian/migrate.py`, `db/migrations/`, `db/init/`, `.env.example`.

## 1. A vehicle reports
Simulators drive vehicles round loops in Bengaluru and post what each brand would send. Voltra sends nested JSON, Kestrel flat imperial JSON, Ironhide CSV; Zephyr and Dune are formats nobody has mapped. They can inject duplicates, late and torn payloads, and odd jumps.
Files: `simulators/voltra.py` (shared movement), `kestrel.py`, `ironhide.py`, `mystery.py`, `fleet.py`.

## 2. Ingest accepts it
`POST /v1/ingest/{brand}` takes one payload per line. It does **not** read them. It copies the exact bytes into `raw.events` with the brand and arrival time, waits for Redpanda to confirm, then answers `202`. No `202` means the sender retries.
Why not parse here: a parsing bug must never lose data. The raw bytes are kept for ever.
Files: `meridian/ingest.py`, `meridian/stream.py` (`Publisher`, topic settings).

## 3. The normalizer translates it
The normalizer reads `raw.events`, finds the brand's **mapping** and produces one **canonical event**: the same fields and units whatever the brand.

A mapping is data, not code: for each canonical field, where to find it and how to convert it (`mph`, `fahrenheit`, `epoch_ms`, ...). See `db/mappings/voltra.v1.json`. Mappings live in the database, have versions, and are reloaded every 5 seconds.

It also builds the **idempotency key** from brand, vehicle, device time and sequence number. The same report always gets the same key.

Success goes to `canonical.events`, with the vehicle ID as the message key, so one vehicle's events stay in the order the normalizer read them. That can differ from the order they were sent, because raw messages have no key and are spread over three partitions. Anything unreadable goes to `quarantine.events` with the reason.
Files: `meridian/normalizer.py`, `meridian/mappings.py`, `meridian/canonical.py`.

## 4. The writer stores it
The writer reads `canonical.events` in batches and inserts into `canonical_events` with `ON CONFLICT DO NOTHING`: a repeated key is ignored. Offsets are committed after the database commit. A row the database can never accept goes to `canonical.rejected`, so it cannot block the rest; a database outage stops the worker, which Docker restarts.

The table is a TimescaleDB **hypertable**: one table to you, split by time underneath.
Files: `meridian/writer.py`, `meridian/db.py`, `db/migrations/001_canonical_events.sql`, `009_vehicle_history_index.sql`.

## 5. The analyzer watches it
A second reader of the same topic keeps one row per vehicle (`vehicle_state`): where it is now. Only an event **newer** than that row changes it, so repeats and late arrivals do nothing.

While updating it checks:
- **geofences:** PostGIS finds which zones contain the point; a change from last time is an enter or exit alert;
- **anomalies:** speed jump, fuel or battery drop, teleport, compared with the previous row;
- **silence:** on a timer, a vehicle unheard of for 60 s is marked stale.

Alerts have a unique constraint, so a repeat adds none.
Files: `meridian/analyzer.py`, `meridian/rules.py`, `db/migrations/005`, `007`, `008`.

## 6. The dashboard shows it
The API serves the built React app and its data. The browser opens a **WebSocket** (a connection the server can push down). Every change to `vehicle_state` takes the next version number; every 0.25 s the server sends rows newer than the last number it sent. A new browser starts at zero, so it gets everything.

Trips are not stored. When you click a vehicle, SQL builds them from history: moving points, split where there is a gap over 5 minutes.
Files: `meridian/api.py`, `meridian/live.py`, `meridian/trips.py`, `dashboard/src/` (`App`, `LiveMap`, `MapView`, `Sidebar`, `live.js`, `api.js`).

## 7. The other path: an unknown format
1. The normalizer sends it to `quarantine.events` (step 3).
2. The quarantine worker stores the exact bytes and reason in the `quarantine` table.
3. In **Mappings** you press *Propose*. The agent gives sample payloads to a **provider**: Claude if a key is set, otherwise a fake that returns recorded answers or a name-matching guess. The model can only fill in a mapping; it cannot write code.
4. The proposal is **tested** on the samples: does it parse at least 90%, are values in range, does reported speed agree with GPS movement (which catches mph read as km/h)?
5. A person approves or rejects. A failed proposal cannot be approved.
6. Approval adds a new mapping version. The quarantine worker notices, converts the parked payloads and publishes them to `canonical.events`, where steps 4 to 6 happen as usual.

Files: `meridian/quarantine.py`, `agent.py`, `providers.py`, `proposal_tests.py`, `baseline.py`, `db/fake_proposals/`, `dashboard/src/Mappings.jsx`.

`meridian/evaluate.py` scores a proposer against labelled formats in `db/eval/`; results are in `docs/eval_results.md`.

## 8. How we know it works
| What | Where |
|---|---|
| Unit and integration tests (integration ones use real Postgres and Redpanda) | `tests/`, `scripts/run_tests.sh` |
| Dashboard tests | `dashboard/src/*.test.jsx`, `scripts/test_dashboard.sh` |
| Kill services under load | `tests/test_chaos.py`, `scripts/chaos.sh` |
| Throughput and latency | `load/`, `docs/benchmarks.md` |
| Query timing | `load/query_tuning.py` |
| CI definition | `.github/workflows/ci.yml` |

## One event, end to end
A Kestrel truck reports 31 mph → ingest stores the bytes and replies `202` → the normalizer applies `kestrel` v1 and writes 49.9 km/h with a key → the writer inserts one row → the analyzer moves the truck, sees it is now inside "MG Road" and records an alert → at the next poll of the live feed, about a quarter of a second later at most, the server sends the change and the dot on your map moves. Measured times for the whole path are in `docs/benchmarks.md`.
