# Benchmarks

Measured on 2026-12-26 and 27. Only figures produced by the commands shown.

## Machine
MacBook Pro, Apple M3 Pro (11 cores, 18 GB), macOS 26.7.3. Docker 29.4.1 (arm64) with 11 CPUs and 7.8 GB. One instance of each service, Redpanda with `--smp=1`. The load generator ran on the same machine.

## Load test
```
scripts/isolated.sh docker compose up -d --build --wait
.venv/bin/pip install -r requirements-load.txt
scripts/isolated.sh .venv/bin/python -m load.run --rates 500 1000 2000 4000 8000 12000 16000 24000
scripts/isolated.sh .venv/bin/python -m load.run --rates 32000 48000
scripts/isolated.sh .venv/bin/python -m load.run --rates 24000
```
Each step ran for 60 s (Locust's time limit, which covered about 55 to 60 s of traffic). Events were Voltra JSON in batches of 100. Latency runs from posting a probe event to receiving it on the dashboard's WebSocket; browser drawing is not included. About 500 probes per step, so p99 rests on the slowest five or so.

A step is **sustained** if at least 95% of the target rate was accepted, no request failed, every accepted event became a row, the workers caught up within 5 s and p99 was at most 2 s.

| Target events/s | Accepted events/s | Events | Stored | Drain s | p50 ms | p95 ms | p99 ms | Sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 500 | 508 | 30,000 | 30,000 | 1.0 | 224 | 345 | 367 | yes |
| 1,000 | 1,015 | 60,000 | 60,000 | 1.0 | 228 | 350 | 372 | yes |
| 2,000 | 2,030 | 120,000 | 120,000 | 1.0 | 233 | 353 | 388 | yes |
| 4,000 | 4,058 | 240,000 | 240,000 | 1.0 | 228 | 358 | 390 | yes |
| 8,000 | 8,111 | 480,000 | 480,000 | 1.1 | 245 | 389 | 469 | yes |
| 12,000 | 12,155 | 720,000 | 720,000 | 1.3 | 262 | 494 | 577 | yes |
| 16,000 | 16,189 | 960,000 | 960,000 | 1.6 | 295 | 583 | 691 | yes |
| 24,000 | 24,238 | 1,440,000 | 1,440,000 | 2.0 | 407 | 759 | 867 | yes |
| 24,000 (repeat) | 24,219 | 1,440,000 | 1,440,000 | 2.5 | 594 | 1032 | 1194 | yes |
| 32,000 | 32,281 | 1,920,000 | 1,920,000 | 9.6 | 4225 | 7715 | 8426 | **no** |

**Sustained: 24,000 events/s.** At 32,000 nothing was lost, but the pipeline fell behind. 48,000 was not run, because the ramp stops at the first failure. PostgreSQL used the most CPU at every step from 8,000 up (84% of one core in the repeat at 24,000); it was sampled once per step, so this suggests where to look and does not prove the limit.

Limits of this test: one brand's format, no faults injected, at most 2,400 vehicles (each reporting 10 times a second), no geofences defined in the test stack, one run per step except 24,000.

## Latency fix
`consume(500, timeout=1)` returns a partial batch only when the timeout ends, so each worker held events back. The normalizer's wait went from 1 s and the analyzer's from 0.2 s to 0.05 s (`BATCH_WAIT_SECONDS`).

| Events/s | p50 before → after | p95 before → after | p99 before → after |
|---:|---|---|---|
| 500 | 694 → 223 ms | 1185 → 351 ms | 1262 → 373 ms |
| 2,000 | 635 → 226 ms | 1106 → 345 ms | 1212 → 364 ms |

`load.run --rates 500 2000`, before and after the change. The dashboard feed polls every 0.25 s, which is now a large part of what remains.

## Query tuning
`scripts/isolated.sh .venv/bin/python -m load.query_tuning`: the trip query for one vehicle's last 24 hours, on 2,000,000 generated rows for 500 vehicles.

| | Median of 7 runs | Plan |
|---|---:|---|
| Without the index | 21.6 ms | parallel sequential scan |
| With `(oem, vehicle_id, ts DESC)` | 1.2 ms | index scan |

## Recovery
`scripts/chaos.sh` sends 40,000 events and 200 unreadable payloads while killing (SIGKILL) the writer, normalizer, analyzer, quarantine, ingest, Redpanda, PostgreSQL, then the writer and normalizer again.

Result, in both of two final runs: 40,000 rows, 40,000 distinct keys, 200 payloads quarantined, every vehicle's state up to date, caught up 10 s after the last send.
