# Meridian

Meridian turns telemetry from different car makers into one event stream, shows the fleet live on a map, and onboards unknown data formats with an AI proposal that a person approves. All brands and data are fictional and generated.

![Live map, then an unknown format proposed, approved and appearing on the map](docs/demo.gif)

The recording uses the built-in fake provider: its mappings are recorded answers, not LLM output.

## Run it
Needs Docker. From the repository root:

```
cp .env.example .env
docker compose --profile demo up -d --build --wait
```

Open <http://127.0.0.1:8001>. Vehicles from three brands move on the map. Two more brands, Zephyr and Dune, have no mapping yet: open **Mappings**, press **Propose a mapping**, check the test results and press **Approve**. Their parked data is replayed and they join the map. Click the map to add a geofence.

Stop with `docker compose --profile demo stop` (your data is kept).

To use a real model, put a key in `MERIDIAN_ANTHROPIC_API_KEY` in `.env` and run `docker compose up -d` again. It then sends sample payloads to Anthropic and costs money.

## Architecture
```mermaid
flowchart LR
    S[OEM simulators] -->|HTTP| I[Ingest API]
    I --> R[(raw.events)]
    R --> N[Normalizer]
    N --> C[(canonical.events)]
    N -->|no mapping or bad data| Q[(quarantine.events)]
    C --> W[Writer] --> DB[(PostgreSQL<br/>TimescaleDB + PostGIS)]
    C --> A[Analyzer<br/>state, geofences, anomalies] --> DB
    Q --> QW[Quarantine worker] --> DB
    QW -->|replay after approval| C
    DB <--> API[API + WebSocket] <--> D[Dashboard<br/>map, alerts, mappings]
    API --> M[Mapping agent<br/>LLM or fake] --> DB
    DB -->|approved mappings| N
```

The three streams are Redpanda topics. Every worker commits its position only after its output is stored, and every write is safe to repeat.

## Benchmarks
Apple M3 Pro, 18 GB, all services and the load generator on one laptop, one instance of each. Commands, method and limits are in [docs/benchmarks.md](docs/benchmarks.md).

| Events/s (target) | p50 ms | p95 ms | p99 ms | Kept up |
|---:|---:|---:|---:|:--|
| 500 | 224 | 345 | 367 | yes |
| 2,000 | 233 | 353 | 388 | yes |
| 8,000 | 245 | 389 | 469 | yes |
| 16,000 | 295 | 583 | 691 | yes |
| 24,000 (two runs) | 407 / 594 | 759 / 1032 | 867 / 1194 | yes |
| 32,000 | 4225 | 7715 | 8426 | no |

Latency is ingest to dashboard WebSocket. Each step lasted up to 60 s.

| Check | Result |
|---|---|
| Services killed nine times during 40,000 events | 40,000 stored, 0 lost, 0 duplicated |
| Trip query, 2,000,000 rows, after adding one index | 21.6 ms → 1.2 ms |
| Mapping baseline (name matching, no LLM) | 21 of 91 fields correct ([details](docs/eval_results.md)) |

No accuracy figure for a real LLM is claimed: none has been measured.

## Develop and test
```
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
docker compose up -d --build --wait
scripts/run_tests.sh          # unit and integration tests
scripts/test_dashboard.sh     # dashboard tests and build, in a Node container
scripts/chaos.sh              # kill services under load, in a separate stack
```
The integration tests run against the running containers, so rebuild after a code change. They leave a few `e2e-` rows in the development database.

## Read more
- [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md): how each part works, following one event
- [docs/decisions.md](docs/decisions.md): each decision and its trade-off
- [docs/INTERVIEW.md](docs/INTERVIEW.md): practice questions
- [SPEC.md](SPEC.md): what was to be built
