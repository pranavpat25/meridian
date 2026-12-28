# Decisions

## 1. Use the `timescaledb-ha` image for PostgreSQL
- **Decision:** run `timescale/timescaledb-ha`, pinned to an exact version.
- **Reason:** it includes both TimescaleDB and PostGIS and has an arm64 build, so we maintain no Dockerfile.
- **Trade-off:** it is a large image (about 860 MB to download) with tools we do not use.

## 2. Redpanda with two listeners
- **Decision:** one dev-mode Redpanda broker, with `redpanda:9092` for containers and `127.0.0.1:19092` for the host.
- **Reason:** a Kafka client reconnects to the address the broker advertises, and `localhost` means something different inside a container. Redpanda needs no JVM or separate coordinator.
- **Why not `localhost`:** it can resolve to IPv6 first, where Docker does not publish the port. That delayed some connections by up to 11 seconds and made a test time out.
- **Trade-off:** one broker means no replication, and dev mode relaxes durability (it does not force every write to disk). A machine crash could lose acknowledged messages, so this must be revisited before measuring the "no event lost" goal (done in decision 38).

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
- **Trade-off:** if a corrected mapping parses the same raw timestamp differently, a replay would create a second row. This is still not handled; see Known limits in the README.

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

## 11. Bad payloads go to a `quarantine.events` topic
- **Decision:** any error while converting a payload, expected or not, sends its original bytes to `quarantine.events` with the reason and the raw topic, partition and offset. That topic never expires data.
- **Reason:** nothing is dropped, and one bad message cannot put the worker in a restart loop. The location lets us trace an entry back to its raw event.
- **Trade-off:** a bug in an adapter quarantines good payloads instead of stopping the worker, so quarantine must be watched. A crash can add the same entry twice; the raw location identifies such repeats.

## 12. Publish, then commit
- **Decision:** the normalizer commits raw offsets only after the broker confirms the whole batch. If publishing fails it exits without committing, and Docker restarts it.
- **Reason:** a crash can repeat messages but not lose them. `event_id` is derived from the idempotency key, so repeats are identical and storage can remove them.
- **Trade-off:** `canonical.events` can contain duplicates. Kafka transactions would avoid that, but the writer must deduplicate anyway because clients also retry.

## 13. A missing Voltra field is an error, a null reading is not
- **Decision:** the Voltra adapter quarantines a payload that lacks a field, but accepts an explicit null for a sensor reading.
- **Reason:** a missing field suggests the format changed; storing nulls would hide that.
- **Trade-off:** a Voltra vehicle that legitimately omits a field is quarantined until the mapping allows it.

## 14. The writer commits to the database before committing offsets
- **Decision:** `meridian/writer.py` inserts up to 500 events in one transaction with `ON CONFLICT DO NOTHING`, and commits the Kafka offsets only afterwards.
- **Reason:** a crash between the two repeats events, which the primary key ignores. The other order would lose them.
- **Trade-off:** at-least-once delivery, so repeats cost some wasted inserts.

## 15. If PostgreSQL is down, the writer exits and Docker restarts it
- **Decision:** database and stream failures are not retried inside the worker. It exits without committing and `restart: on-failure` starts it again.
- **Reason:** one recovery path, the same as a crash, and the same as the normalizer. A retry loop would also have to keep the consumer group membership alive.
- **Trade-off:** noisy logs during an outage, and recovery waits for Docker's restart delay, which grows up to about a minute.

## 16. Events the database refuses go to `canonical.rejected`
- **Decision:** if a batch fails because of its data, the events are inserted one at a time, and the refused ones are published to `canonical.rejected` with a reason and their source location. That topic never expires.
- **Reason:** one bad event must not block the rest or be dropped. It is kept apart from `quarantine.events`, which holds raw payloads of formats we cannot read.
- **Trade-off:** someone has to watch a second topic. Only data, integrity and size-limit errors count as the event's fault; an unforeseen error of another kind would stall the writer (without losing anything).

## 17. `canonical.events` now keeps data forever
- **Decision:** replaces the default 7-day retention chosen for the normalizer.
- **Reason:** once the normalizer has committed a raw offset, the canonical topic is the only queued copy. A writer outage longer than the retention would lose events.
- **Trade-off:** more disk. A production system would use a long, finite retention and alert on writer lag.

## 18. Migrations run in a one-shot `migrate` service
- **Decision:** `docker compose up` runs `meridian.migrate` once; the writer starts only after it succeeds.
- **Reason:** the schema is ready before anything writes, and only one process migrates.
- **Trade-off:** one more service, and a failed migration blocks the writer until fixed.

## 19. CI runs the same Compose stack as local development
- **Decision:** GitHub Actions runs the unit tests, then starts `docker compose` and runs the integration and end-to-end tests.
- **Reason:** one definition of the environment, and the first run starts from empty volumes, which a developer machine rarely does.
- **Trade-off:** slower than mocked services, and the runner is amd64 while development is arm64.

## 20. Test databases refuse connections before being dropped
- **Decision:** the test fixture sets `ALLOW_CONNECTIONS false`, then drops with `FORCE`.
- **Reason:** a TimescaleDB background worker could reconnect during the drop, which failed a test run intermittently.
- **Trade-off:** none beyond one more statement.

## 21. Mappings are declarative data in PostgreSQL
- **Decision:** one JSON spec per OEM and version (`mappings` table), interpreted by `meridian/mappings.py`. The shipped specs live in `db/mappings/` and are seeded by `migrate`. The normalizer reloads them every 5 seconds and tries the newest version first.
- **Reason:** a new format needs a row, not a deployment, and a spec cannot run code, so one proposed by an LLM is harmless to evaluate.
- **Trade-off:** the engine only does what it was built for (paths, time formats, four unit conversions, a ratio). A format needing more logic needs an engine change.

## 22. Fuel is stored as a percentage
- **Decision:** a gallon reading becomes `fuel_pct` by dividing it by the tank capacity. Gallons convert to litres inside that calculation.
- **Reason:** canonical v1 has no litres field, and changing the schema was not needed for any feature.
- **Trade-off:** the absolute fuel volume is kept only in the raw payload.

## 23. Device time must be plausible
- **Decision:** a payload dated before 2000 or more than 24 hours after it was received is quarantined (5 minutes since decision 39).
- **Reason:** a broken device clock would store rows in the wrong place and break trips and latest position.
- **Trade-off:** fixed limits. Late data is still accepted, however old since 2000.

## 24. A fleet sender with injected faults
- **Decision:** `simulators/fleet.py` drives all brands in real time, retries a batch until it gets 202, and can duplicate, delay and corrupt payloads, cause sudden jumps and emit two unmapped formats.
- **Reason:** the demo, the anomaly rules and the chaos test all need realistic bad traffic.
- **Trade-off:** it is a test tool, not a load generator; load testing uses Locust.

## 25. A quarantine worker loads the topic into a table and replays
- **Decision:** `meridian/quarantine.py` stores `quarantine.events` in a table keyed by raw topic, partition and offset. When an OEM gets a new mapping, it converts that OEM's pending rows and publishes the successes straight to `canonical.events`.
- **Reason:** the table can be queried by the dashboard and the agent. Replaying through `raw.events` would copy raw data and race the normalizer's mapping refresh.
- **Trade-off:** conversion happens in two workers (both use `mappings.py`). Rows that stay unreadable, such as torn payloads, stay pending for good.

## 26. The agent proposes; tests and a person decide
- **Decision:** the provider returns a declarative spec. It is validated, run against the quarantined samples (parse rate, ranges, unique keys, GPS agreement with speed and odometer), stored as a proposal, and only a person's approval creates a mapping. A proposal that fails its tests cannot be approved.
- **Reason:** payloads are untrusted and models make mistakes; the GPS checks catch a missed unit conversion, which range checks do not.
- **Trade-off:** the GPS checks need consecutive samples from moving vehicles, and a format with no position gets no unit check.

## 27. Claude behind a provider interface, with a fake by default
- **Decision:** with `MERIDIAN_ANTHROPIC_API_KEY` set, `claude-opus-5-6` is called with structured outputs; otherwise a fake returns recorded answers for the demo formats and falls back to name matching.
- **Reason:** tests and the demo run offline and free. The project-specific variable name avoids picking up a key that happens to be in the shell.
- **Trade-off:** the fake says nothing about model accuracy, and the real call has only been tested against a stub until a key is used. Sample payloads leave the machine when a real key is set.

## 28. Mappings are evaluated on values, field by field
- **Decision:** ten labelled formats in `db/eval/`. A field is correct if the proposed mapping produces the same value as the label on every sample. Whether the whole spec is usable is reported separately.
- **Reason:** source and column names are arbitrary, and all-or-nothing scoring would flatter whatever is compared with the baseline.
- **Trade-off:** a small synthetic set; it shows differences between methods, not real-world accuracy.

## 29. One API service also serves the dashboard
- **Decision:** `meridian/api.py` serves the JSON API and the built React files. Changes require an `X-Meridian` header and a known Host name; there are no user accounts.
- **Reason:** one origin needs no CORS setup, and the header stops another website in the same browser from approving a mapping.
- **Trade-off:** anyone who can reach the port can approve. It is bound to localhost only.

## 30. Node runs only in containers
- **Decision:** the dashboard is built in a Docker build stage and tested with `scripts/test_dashboard.sh`.
- **Reason:** nothing to install on the host, and the same Node version everywhere.
- **Trade-off:** slower than a local `npm test`.

## 31. A separate analyzer keeps vehicle state
- **Decision:** `meridian/analyzer.py` consumes `canonical.events` and upserts one row per vehicle. Only an event with a newer device time changes it.
- **Reason:** analysis faults cannot stop storage, and redelivered or late events are harmless without extra bookkeeping.
- **Trade-off:** a late event never affects state or (later) alerts, and the map can briefly disagree with history.

## 32. The WebSocket feed polls a version column
- **Decision:** every change takes the next number from a sequence; each connection asks every 0.25 s for rows above the last number it sent.
- **Reason:** no extra broker or LISTEN/NOTIFY, and a new client gets a snapshot with the same query. It relies on the analyzer being the only writer, so numbers become visible in order.
- **Trade-off:** up to 0.25 s added latency and one query per client per interval. Running two analyzers would need another scheme.

## 33. Geofence crossings are found by the analyzer with PostGIS
- **Decision:** zones are stored as polygons (the API creates circles). One query per batch finds which zones contain each position; a change from the vehicle's last set raises an alert.
- **Reason:** the database does the geometry, with an index, and remembering the set makes redelivery silent.
- **Trade-off:** a vehicle that passes through a small zone between two reports is missed.

## 34. Anomaly rules are simple, fixed thresholds
- **Decision:** `meridian/rules.py` flags speed jumps, fuel or battery drops and teleports by comparing consecutive events; the analyzer flags silence on a timer, only when it has no backlog (see decision 40).
- **Reason:** each rule can be explained and tested, and needs only the previous state.
- **Trade-off:** thresholds are tuned to the simulators, a refuel between reports hides a drop, and out-of-order events are not examined.

## 35. Acknowledge only what is on disk, and test by killing services
- **Decision:** durable topics set `write.caching=false`; consumers use a 10 s session timeout; long-running services restart. `tests/test_chaos.py` kills services with SIGKILL under load in a separate copy of the stack (`scripts/chaos.sh`) and checks every event is stored exactly once.
- **Reason:** Redpanda's dev mode acknowledges before writing to disk, and "no loss" is a claim to test, not assume.
- **Trade-off:** each write waits for the disk. The test kills processes, not the machine, so it does not prove safety against power loss. This entry was wrong about the disk until decision 38: the broker was still skipping fsync.

## 36. One index for vehicle history, added after measuring
- **Decision:** `(oem, vehicle_id, ts DESC)` on `canonical_events`.
- **Reason:** on 2,000,000 generated rows the trip query went from a median of 36.4 ms to 1.2 ms (`scripts/isolated.sh .venv/bin/python -m load.query_tuning`).
- **Trade-off:** every insert maintains one more index; the load test figures include that cost.

## 37. "Sustained" has a written definition
- **Decision:** a load step counts only if 95% of the target was accepted, nothing failed, every accepted event was stored, workers caught up within 5 s and p99 was at most 2 s.
- **Reason:** "accepted by the API" alone would have called 32,000 events/s a success while p99 latency was over 12 s.
- **Trade-off:** the limits are a judgement; other limits would give another headline figure.

## 38. The broker must not skip fsync
- **Decision:** Redpanda starts with `--unsafe-bypass-fsync=false`, and a test reads the running broker's flags.
- **Reason:** `write.caching=false` alone did not do what decision 35 claimed. Dev mode adds `--unsafe-bypass-fsync=true`, so a 202 could be sent before the data was on disk. Removing the mode is not enough, because the image's own config also turns the bypass on.
- **Trade-off:** each acknowledgement waits for a real fsync. No test cuts the power, so this rests on the broker's documented behaviour, and on Docker's virtual disk passing the flush on to the Mac.

## 39. A fast device clock must not freeze a vehicle
- **Decision:** device time may be at most 5 minutes ahead of ours, instead of 24 hours. An event too old to change a vehicle's state still counts as hearing from it.
- **Reason:** the analyzer ignores events older than the vehicle's state, so one reading 23 hours ahead froze the vehicle on the map for 23 hours and marked it stale while it was still reporting.
- **Trade-off:** a device whose clock is always more than 5 minutes fast is quarantined until the clock is fixed. A reading up to 5 minutes ahead can still freeze the position for that long.

## 40. Silence is checked on a timer, not when idle
- **Decision:** the analyzer looks for silent vehicles every 5 seconds, unless it holds no partitions or has seen a message in the last 5 seconds that waited more than 5 seconds.
- **Reason:** the check used to run only when a poll returned nothing. With constant traffic that never happens, so no vehicle was ever marked stale. It could also run just after a restart, before the backlog was visible.
- **Trade-off:** while the analyzer is more than 5 seconds behind, silence is not reported at all. If the normalizer stops, every vehicle still looks silent.

## 41. Ingest refuses other websites
- **Decision:** `POST /v1/ingest/{oem}` returns 403 when the `Origin` header names another site, and unknown Host names are refused, as in the dashboard API.
- **Reason:** a page open in the developer's browser could post fake telemetry to `127.0.0.1:8000`. Listening on localhost only does not stop that.
- **Trade-off:** this is not authentication. Any program on the machine can still send events, and a new host name must be added to the list.

## 42. Numeric vehicle IDs and text sequences are read
- **Decision:** in JSON, a whole-number vehicle ID becomes text and a sequence made only of digits becomes a number.
- **Reason:** both are common, and no mapping could express them, so such formats stayed in quarantine for good.
- **Trade-off:** the ID `1234` and the text `"1234"` are now the same vehicle. Decimals, booleans and signed text are still refused.

## 43. Drawing a zone around a vehicle is not an entry
- **Decision:** before comparing, the analyzer also looks up which zones contain each vehicle's last known position, and treats it as already inside those.
- **Reason:** a new zone is missing from the remembered set, so every vehicle already inside it raised a false "entered" alert. Ignoring new zones for a while would have hidden vehicles that really drive in.
- **Trade-off:** the zone query checks one more point per vehicle in each batch.
