# Load profile: started and paused on 2026-12-13

The owner paused the streaming project until the direction is reviewed. The load profile (task:
named load profiles, a measurable pipeline under load, a ramped `load-test` command, fixes for
what does not survive volume) was **started and stopped early**. Nothing about it has been run
against Postgres, Kafka, Flink or any container, and none of it is wired into the CLI, compose
or the README, so the default (`demo`) behaviour is unchanged.

**What exists** (all in `services/simulator`, pure Python, unit-tested only where listed):

- `profiles.py`: `FWS_LOAD_PROFILE=demo|load` and `LoadConfig` (`FWS_LOAD_*` variables: seed,
  rate, flights, horizon, passengers, bookings, batch size, canaries, pinned storm airports).
- `pacing.py`: `Pacer` (token bucket, counts dropped credit when the writer falls behind) and
  `RateMeter` (changes and rows per second).
- `loadgen.py`: `LoadGenerator`, deterministic from the seed: hub weights, time-of-day curve,
  storm episodes per airport and day (more and longer delays, cancellations), knock-on delays,
  a passenger base with a heavy tail, itineraries chained through hubs, canary flights.
- `db.py` additions: `write_batch` (one transaction, `executemany`), `prune_batch`,
  `load_flights`, `next_booking_serial`, `counts`, `delete_all` (DELETE, not TRUNCATE, so deletes
  reach CDC), `set_synchronous_commit`. Not called by anything yet and not run against Postgres.
- `tests/test_loadgen.py`: determinism, tick size, pacer, rate meter, config validation.
  CI-relevant checks pass locally: `ruff check .` and `SKIP_FLINK_TESTS=1 pytest` (the Flink SQL
  logic tests need docker and were not run here).

**What does not exist yet:** the runner that paces and writes (`run_step`, seeding, canary
commits), the `fws-sim run --profile load` wiring, the `fws-load-test` package (probes for
Postgres WAL and slots, Kafka lag, Flink checkpoints and backpressure, lake file counts, canary
end-to-end lag, report maths, CSV and Markdown report, stop rule), tests for the distributions
and the report maths, the dashboard's bounded time windows and result cache, the Paimon bucket
and compaction knobs, Postgres WAL settings and compose memory limits, and the README section.
The design notes behind these are in the history of this task; the first run on the machine must
still be treated as unmeasured. Any sustained rate it eventually reports is a measured property
of the machine it ran on, not a capacity claim.

---

# Status: all seven tasks written, nothing new run end to end

Branch `zander`, draft PR #1 on `juniorverli/flight-weather-streamhouse` ("WIP: flight-weather-streamhouse
(sink switchable, awaiting table-format benchmark)"). Not merged, not marked ready.

**Working mode of this session:** another job was using the laptop for a memory-heavy benchmark, so
no container, compose stack, Flink, Kafka, Postgres, RustFS or Polaris was started. The code was
written and tested with pure Python, static checks and the GitHub Actions Flink SQL logic harness.
The end-to-end run is the next, separate step.

## What changed (by task)

1. **Rename** to flight-weather-streamhouse: root project, compose `name:`, `fws-*` Python
   distributions and `fws_*` modules, CLIs `fws-sim|fws-weather|fws-dashboard`, images
   `fws-*:local` (`fws-flink:<sink>`), `/opt/fws` in the Flink image, pipeline names
   `fws-ingest-cdc`/`fws-processing`, User-Agent, dashboard title, demo S3 keys `fws-local-*`.
   Kept: Paimon database `streamhouse`, the airline "Streamhouse Air", replication slot names.
2. **Switchable sink** via `FWS_SINK` (`paimon-table-location` default, `paimon-polaris`,
   `iceberg-polaris`). `00_sources_sinks.sql` became `00_sources.sql` plus `sinks/<mode>.sql`; the
   catalog is now called `lake` in every mode; `10_views.sql` business logic unchanged apart from
   the forecast (task 3). Polaris 1.9.1 (arm64 image confirmed on Docker Hub) and `polaris-init`
   under compose profile `polaris`; the Flink image gets `paimon-iceberg` 2.1.1,
   `iceberg-flink-runtime-2.2` 1.12.0 and `iceberg-aws-bundle` 1.12.0 only for the Polaris sinks
   (all three exist on Maven Central). `scripts/up.sh` sets sink and profiles. The dashboard reads by
   path or through Polaris (token, `GET .../tables/<t>`, `iceberg_scan(metadata-location)`).
3. **TAF**: `taf.py`, topic `weather.forecasts` (one record per airport, array of classified
   periods), poller loop with a separate forecast interval (default 30 min live, 30 s replay),
   recorded sample `data/sample/taf_recorded.json` (one request on 2026-12-12), synthetic
   `taf_scenario.json`. Flink: `forecast` source, `forecast_periods` view (UNNEST), per-flight
   `origin_fc_*`/`dest_fc_*`/`forecast_score` over a window of one hour either side of departure
   or arrival, `forecast_score` and reasons `FORECAST_SEVERE_WEATHER`/`FORECAST_MODERATE_WEATHER` in
   `connection_risk`, rule "SEVERE forecast and under 90 minutes is at least MEDIUM". New sink table
   `forecast_latest`. Dashboard: forecast columns, SEVERE forecast puts a flight on the at-risk
   list, `/api/forecast`. 34 Flink SQL logic tests (was 27).
4. **Read-only users** (config and docs only): `docker/rustfs/create-reader.sh` (compose profile
   `readonly`; RustFS admin API: policy `fws-warehouse-read`, user `fws-reader`), the Polaris
   principal `fws_reader` with read grants in `docker/polaris/bootstrap.sh`, `scripts/up.sh --readonly`.
5. **Integration smoke test**: `tests/integration/test_smoke.py`, marker `integration`, skipped
   unless `FWS_INTEGRATION=1`. Never run.
6. **README** rewritten in full.
7. uv, Dockerfiles, pytest, no secrets (all credentials are marked local-only defaults).

## What was run in this session

- `uv sync`, `ruff check`, `SKIP_FLINK_TESTS=1 uv run pytest`: 198 passed, 36 skipped (the skipped
  are 34 Flink SQL logic tests and 2 integration tests).
- `docker-compose config --services` (render only, no containers) for the default, `polaris` and
  `polaris,readonly` profiles: the file parses and resolves.
- `sh -n` / `bash -n` on the new shell scripts.
- Small HTTP reads: one TAF request to aviationweather.gov (the recorded sample), Docker Hub tag
  metadata (Polaris 1.9.1 arm64), three Maven Central HEAD requests, the Polaris 1.9.1 management
  API spec from GitHub.
- GitHub Actions: see the PR checks. The first run of the new SQL planned and accepted every
  statement but failed on "Insufficient number of network buffers" in the small test cluster; the
  test cluster now gets 128 MB of network memory. **After that fix CI is green** (run 48959268957 on
  f5393e4), including the 34 Flink SQL logic tests with the forecast cases and the real
  `forecast_periods` UNNEST view, in batch mode only.

## What was NOT run (and must not be assumed to work)

- **The default stack itself** since the rename, the SQL split and the forecast changes. The
  verified run below was before them. In particular: the new Flink streaming plan (UNNEST of a
  JSON array of rows from `upsert-kafka`, two more joins and two aggregations, five instead of
  four sinks), the `lake` catalog name, the renamed image names and CLI entry points inside the
  Docker images, the new default S3 keys.
- `paimon-polaris` and `iceberg-polaris`: the Flink image with the Iceberg jars, `CREATE CATALOG`
  against Polaris, the Paimon `rest-catalog` options, Iceberg v2 upsert (`write.upsert.enabled`),
  `polaris-init`, the dashboard's Polaris lookup. They follow juniorverli/paimon-iceberg-bench,
  whose smoke run had Polaris accept Paimon's Iceberg commits (16 commits, 0 failures) with
  Paimon 2.1.1 / Flink 2.2.2 / RustFS 1.0.7; none of it was run here.
- Compose behaviour of `depends_on ... required: false` on services in an inactive profile (the
  file renders, runtime not tried), and Podman.
- The read-only RustFS user (RustFS admin API calls) and the read-only Polaris principal.
- Live TAF polling from the container (only mocks and the recorded response).
- The integration smoke test.
- DuckDB reading through Polaris metadata for the native Iceberg tables.

## Things most likely to need a fix on the first real run

- Polaris management API: grants are sent in the spec's `{"grant": {...}}` shape; the benchmark
  sent the bare object and only ever used `root`, so the reader grants are the least certain part.
- `bootstrap.sh` assumes `sh` and `curl` exist in the Polaris image (the benchmark's health check
  uses curl there) and runs as root to write the credentials volume.
- RustFS admin API bodies are plain JSON per its documentation; if they must be encrypted like
  MinIO's `madmin` format, the read-only user script needs `rc` or `mc` instead.
- Flink: `LISTAGG`-free design on purpose; the worst forecast period is chosen with
  `MAX(CONCAT(rank, ':', hazards))`. If the streaming plan needs more memory than the 2304m
  TaskManager, raise `taskmanager.memory.process.size` or the network memory.
- Paimon `rest-catalog` metadata: Polaris catalog base location must be `<paimon warehouse>/iceberg`
  (`s3://warehouse/paimon/iceberg`), as in the benchmark; changing the Paimon warehouse path
  means changing `bootstrap.sh` too.
- Polaris keeps its state in memory: after a Polaris restart the table registrations are gone.

## Verification checklist for the end-to-end run

Default sink first; stop at the first failure and fix it before the Polaris sinks.

- [ ] `uv sync --all-packages --frozen && uv run ruff check . && uv run pytest -q` (with docker: runs the Flink SQL tests too)
- [ ] `WEATHER_MODE=replay scripts/up.sh` (or `docker compose up --build`): all images build, both Flink jobs RUNNING, zero failed tasks
- [ ] Dashboard at :8000 shows tiles, flights, passengers, weather and (replay) the forecast table with Frankfurt SEVERE
- [ ] `docker compose exec simulator fws-sim delay <flight> --minutes 90`: visible in `connection_risk`/`flight_state` in about 10 s
- [ ] Replay storm and forecast: a flight from or to Frankfurt gets `forecast_score = 2` and a connection through it shows `FORECAST_SEVERE_WEATHER`
- [ ] Live mode: METAR and TAF polling work inside the container (check the `weather` logs: "published N observations / N forecasts")
- [ ] `FWS_INTEGRATION=1 uv run pytest tests/integration -v -s`
- [ ] `scripts/up.sh --readonly`: `fws-reader` can list and read `warehouse` but cannot write or delete (try `curl --aws-sigv4`), dashboard still works
- [ ] `docker compose down -v`, then `scripts/up.sh paimon-polaris`: image builds with the Iceberg jars, `polaris-init` exits 0, both jobs RUNNING, tables registered in Polaris (`GET /api/catalog/v1/fws_paimon/namespaces/streamhouse/tables`), dashboard reads through Polaris as `fws_reader`
- [ ] `docker compose down -v`, then `scripts/up.sh iceberg-polaris`: same checks; the delay appears in the Iceberg-read table
- [ ] Record results here, including freshness (seconds from change to dashboard) per sink, and feed them to the table-format decision
- [x] CI green on the PR at f5393e4 (batch-mode Flink SQL logic tests only; streaming plan not yet run)

---

# Earlier verified run (2026-12-11, before the changes below)

Branch `zander`. The owner paused this to benchmark Paimon-with-Iceberg-metadata against native
Iceberg first. Everything below was run on an aarch64 Linux laptop (14.8 GB RAM) with rootless
Podman 5.8.6 and the standalone `docker-compose` v5.8.1 binary talking to Podman's socket
(`COMPOSE_BAKE=false`). Not run with Docker itself.

## What worked end to end then

```
Postgres 17 --Flink CDC--> Kafka (compacted topics) --Flink SQL--> Paimon on RustFS --Iceberg metadata--> DuckDB --> dashboard
                                weather poller --> Kafka ------^
```

- `docker compose up` from a clean state (volumes removed) brings up Postgres, Kafka, RustFS, Flink
  (JobManager + TaskManager), the simulator, the weather poller and the dashboard; two Flink SQL
  jobs are submitted by one-shot containers. Both jobs reach RUNNING, zero failed tasks.
- A change in Postgres (a flight delay) shows up in the Iceberg-read `connection_risk` table about
  6 seconds later (10 s checkpoint, full compaction on every commit), with the risk recomputed.
- Weather: real METARs from `aviationweather.gov/api/data/metar` were parsed and classified from the
  host (live mode). The container run used replay mode (`WEATHER_MODE=replay`, synthetic storm).
- The dashboard (FastAPI + DuckDB `iceberg_scan`) served live data from RustFS inside the stack and
  was screenshotted against the storm scenario.
- 171 tests pass locally (`uv run pytest`, 23 s): simulator logic, METAR parsing, risk rules, the
  poller (mock HTTP, cache, ETag, replay), dashboard SQL on real DuckDB over Parquet, static checks
  of the Flink SQL, and 27 Flink SQL logic cases.

## Tables at that time (Paimon, database `streamhouse`; see README for the current five)

`flight_state` (flight + weather at both ends), `connection_risk` (per passenger connection:
HIGH / MEDIUM / LOW / CLOSED with reasons), `flight_impact` (booked pax, HIGH/MEDIUM connection
counts per flight), `weather_latest`. Business rules: `sql/processing/10_views.sql`.

## Versions that worked

| Component | Version |
|---|---|
| Flink | 2.2.2 (`apache/flink:2.2.2-java17`, multi-arch) |
| Paimon | 2.1.1 (`paimon-flink-2.2`, `paimon-s3`) |
| Flink CDC Postgres | 3.7.0-2.2 (`flink-sql-connector-postgres-cdc`) |
| Flink Kafka connector | 5.1.0-2.2 |
| Hadoop client jars | 3.4.3 (`hadoop-client-api`, `hadoop-client-runtime`) |
| Kafka | `apache/kafka:4.2.2`, KRaft, single node |
| Postgres | `postgres:17.10-alpine` |
| Object store | `rustfs/rustfs:1.0.7` (multi-arch) |
| DuckDB | 1.5.6 (lock file); also 1.4.4 and 1.5.2 read the tables. **2.0.1 does not.** |
| Python / uv | 3.12 / 0.13.14 |

## Not done at that time (the list above is current)

- Full README (design decisions, components table, limits), as the task specified.
- CI has been written (`.github/workflows/ci.yml`) but its result is not part of this status; see the PR.
- Integration smoke test against a running compose stack (only done by hand).
- Trino reader. No read-only object-store user for the dashboard (it uses the same credentials as
  the writer; the app only issues SELECTs).
- TAF forecasts (METAR observations only). No Flink HA; a JobManager restart loses the jobs and
  the one-shot submitters must be re-run (`docker compose up sql-ingest sql-processing`).
- Not verified: live weather inside the container (only from the host), a run longer than a few
  minutes, behaviour after a Flink restore from checkpoint, anything with Docker proper.

## Lessons for the Paimon-vs-Iceberg benchmark

**Paimon + Iceberg metadata**
- `'metadata.iceberg.storage' = 'table-location'` writes `<table>/metadata/vN.metadata.json` and
  `version-hint.text` next to the Paimon table; no catalog service needed. A table with no commit
  has no Iceberg metadata yet (DuckDB: "no version-hint could be found").
- Primary-key tables only publish fully compacted (top-level LSM) files to Iceberg readers. We set
  `'full-compaction.delta-commits' = '1'`, i.e. a compaction on every checkpoint. That is a
  deliberate freshness-for-write-cost trade; it will matter in any benchmark.
- Paimon numbers columns from field id 0. DuckDB 2.0.1's iceberg extension rejects id <= 0
  (`Invalid field id 0 for column ...`, `iceberg_column_definition.cpp`); 1.4.4 / 1.5.x accept it.
  Native Iceberg ids start at 1, so this is a Paimon-specific compatibility risk for readers.
- `TIMESTAMP_LTZ(3)` is fine; Iceberg metadata requires precision 3-6.
- Paimon needs Hadoop classes on the Flink classpath even for S3 (`ClassNotFoundException:
  org.apache.hadoop.conf.Configuration` at `CREATE CATALOG`): add `hadoop-client-api` and
  `hadoop-client-runtime` plus `paimon-s3` to `lib/`.
- Paimon refuses Flink's sink materializer: `table.exec.sink.upsert-materialize = NONE`. Retraction
  order then depends on the job running at parallelism 1.

**Flink 2.x / SQL**
- Config is `config.yaml`; `FLINK_PROPERTIES` works and the image entrypoint applies it even for
  pass-through commands such as `sql-client.sh`. Set `rest.address` for the client.
- `sql-client.sh -f` exits 0 when a statement fails. The runner script greps the output and polls
  `/jobs/overview` instead.
- `raw` is a reserved word. The tableau width option is `table.display.max-column-width`.
- Flink SQL logic can be tested without a cluster image of your own: start a stock
  `apache/flink` container, `start-cluster.sh`, then `sql-client.sh -f` in batch mode with `VALUES`
  views (see `tests/flink_sql/`). About 16 s for 27 cases.

**Flink CDC (Postgres)**
- Several `postgres-cdc` sources in one TaskManager collide on Debezium JMX metrics (default server
  name `postgres_cdc_source`) and stall about 60 s retrying. Fix: a distinct
  `'debezium.database.server.name'` per source. `REPLICA IDENTITY FULL` is needed for updates and
  deletes. Replication slots survive job cancellation.

**RustFS 1.0.7**
- Worked unmodified with Flink/Paimon (`s3.endpoint=http://rustfs:9000`, path-style access) and with
  DuckDB httpfs (`URL_STYLE path`, `USE_SSL false`). No incompatibility seen.
- Health endpoint `/health/ready`; runs as uid 10001 with `/data` pre-owned by it, so a named volume
  just works; image contains `curl`, and `curl --aws-sigv4` creates the bucket (HTTP 200, 409 if it
  exists). Not tested: IAM users and policies, performance, large multipart uploads.
- MinIO: the official `minio/minio` image cannot be pulled (access denied on Docker Hub and Quay);
  the repo is archived, last tag `RELEASE.2025-10-15T17-29-55Z`. A from-source build worked (~4 min).

**Resources (idle-ish load: 77 flights, 400 bookings, one event every few seconds)**
- TaskManager 1.5 GB, JobManager 0.9 GB, Kafka 0.37 GB, everything else under 0.1 GB each: about
  3 GB for the whole stack. Configured Flink process sizes: JM 1280m, TM 2304m, 4 slots. The two
  jobs run at parallelism 1.

**Podman**
- Image names must be fully qualified (`docker.io/...`). Compose-built images get tagged
  `docker.io/library/<name>`.

**Other**
- DuckDB's Python client needs `pytz` to return `TIMESTAMPTZ` values.
- aviationweather.gov: `visib` can be `"6+"` (statute miles), `wdir` can be `"VRB"`; 100 requests
  per minute limit, custom user agent requested; one request for all stations is enough.
