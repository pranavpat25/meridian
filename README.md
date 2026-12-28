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
| 500 | 217 | 335 | 365 | yes |
| 2,000 | 217 | 336 | 359 | yes |
| 8,000 | 241 | 397 | 483 | yes |
| 16,000 | 299 | 620 | 726 | yes |
| 24,000 (two runs) | 438 / 497 | 781 / 877 | 866 / 1046 | yes |
| 32,000 | over 6460 | over 11684 | over 12373 | no |

Latency is ingest to dashboard WebSocket. Each step lasted up to 60 s. At 32,000 the slowest probes were lost, so those figures are lower bounds.

| Check | Result |
|---|---|
| Services killed nine times during 40,000 events (two runs, same result) | 40,000 stored, 0 lost, 0 duplicated |
| Trip query, 2,000,000 rows, after adding one index | 36.4 ms → 1.2 ms |
| Mapping baseline (name matching, no LLM) | 21 of 91 fields correct ([details](docs/eval_results.md)) |

No accuracy figure for a real LLM is claimed: none has been measured.

## Known limits
- **The real model has never been called.** The request to Claude is tested only against a stub, so the demo and every test use recorded answers or name matching.
- **The automatic checks can pass a wrong mapping.** Known cases: latitude and longitude swapped, day and month swapped, a missed Fahrenheit conversion, a missed mph or miles conversion when a vehicle's samples are over 60 s apart, and a mapping with no position or speed. They also do not check that a new version still reads the payloads the old one handled. The person approving is the real safeguard.
- **A wrong mapping cannot be corrected afterwards.** Once its events are stored, a better version changes only new ones: parked payloads are replayed once, and a repeated key is ignored. The raw bytes are kept, but there is no command to process them again.
- **One vehicle's events can arrive out of order.** Raw messages have no key, so after a backlog the analyzer may see a newer event first and skip the older one. Stored history and trips are complete, but the map's alerts can miss a crossing or an anomaly.
- **The chaos test proves only part of the recovery claim.** It checks the final rows, not that a kill landed between writing and committing. It runs far below the peak rate, does not count repeated quarantine rows, does not kill anything during a replay, and kills processes rather than cutting the power.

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

## How it was built
This project was built with [Claude Code](https://claude.com/claude-code), Anthropic's coding agent. Commits it helped write carry a `Co-Authored-By` line.

## Read more
- [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md): how each part works, following one event
- [docs/decisions.md](docs/decisions.md): each decision and its trade-off
- [SPEC.md](SPEC.md): what was to be built

## License
[MIT](LICENSE)
