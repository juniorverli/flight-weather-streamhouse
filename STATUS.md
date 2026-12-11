# Status: parked, task list not started (code unchanged since the verified slice)

**Parked on request of the owner (laptop short on memory).** The repository was renamed on GitHub to
`juniorverli/flight-weather-streamhouse`; the local `origin` now points there. **No code, SQL,
compose or README changes have been made in this session.** Nothing below the "Resume plan" was
re-run; the "What works" sections describe the earlier verified run only.

## Resume plan (nothing here is done yet)

Working mode when resuming under low memory: no containers; ruff, `uv sync`, pure-Python tests and
`SKIP_FLINK_TESTS=1` only. Keep the verified Paimon + `table-location` path as the default and put
every new, unrun piece behind configuration.

1. **Rename** `streamhouse-open` to `flight-weather-streamhouse`: README title, root `pyproject.toml`
   name, compose header and a top-level `name:`, HTTP User-Agent in `sources.py` (and its test),
   dashboard title. Planned: Python distributions/modules `streamhouse-*`/`streamhouse_*` to
   `fws-*`/`fws_*`, images `fws-*:local`, CLI names `fws-sim|fws-weather|fws-dashboard`, new settings
   prefixed `FWS_`. Keep the Paimon database name `streamhouse` and the fictional airline. Re-run
   `uv lock`, update the Dockerfile `COPY`/`mkdir` paths, `uv run ruff check . && uv run pytest`.
2. **Switchable sink** (one setting, e.g. `FWS_SINK`): `paimon-table-location` (default, verified),
   `paimon-polaris` (`metadata.iceberg.storage = rest-catalog`, unverified), `iceberg-polaris` (native
   Iceberg through Polaris REST, unverified). Plan: split `00_sources_sinks.sql` into a sources file
   and one sink file per mode that defines catalog `lake` and the four tables; point `20_insert.sql`
   at `lake.streamhouse.*`; leave `10_views.sql` untouched. `run-sql.sh` picks the sink file from
   `FWS_SINK`. Extend `tests/test_sql_static.py` to check every sink file has the same four tables
   and columns. Add Polaris (pinned release, arm64 image; confirm the tag on Docker Hub) to compose
   under a profile, plus a bootstrap one-shot that creates the catalog and a principal. The Iceberg
   Flink runtime jar for Flink 2.2 and `iceberg-aws-bundle` must be checked against Maven Central
   before pinning; the Polaris benchmark smoke run used Paimon 2.1.1 / Flink 2.2.2 / RustFS 1.0.7
   (16 commits, 0 failures). Reference setup: `juniorverli/paimon-iceberg-bench`.
3. **TAF** next to METAR in the poller (`aviationweather.gov/api/data/taf`): parser with recorded
   samples, topic `weather.forecasts`, a forecast-risk classification reusing `risk.py`, a
   `forecast_risk` per flight at departure/arrival time, and new cases in
   `tests/flink_sql/test_logic.py`. Record the TAF sample with one polite request.
4. **Read-only storage user** for the dashboard and DuckDB readers (RustFS IAM user with a read
   policy on `warehouse/*`, config and docs only; unverified until run).
5. **Integration smoke test** (`@pytest.mark.integration`, skipped unless `FWS_INTEGRATION=1`): compose
   up, simulate a delay, assert it appears in the Iceberg-read `connection_risk` within a timeout.
   Write it, do not run it under low memory.
6. **Full README**: summary, why (Confluent River Air workshop credit), Mermaid architecture,
   components table with pinned versions, quickstart, dashboard, design decisions and trade-offs
   (Flink CDC vs Debezium + Kafka Connect, Paimon vs Iceberg and the switchable sink, RustFS
   instead of MinIO, catalog), limits, tests, MIT. Say plainly what is verified and what is not.
7. Keep: uv, Dockerfiles, pytest, CI green, no secrets (local-only defaults marked).

### Resume checklist when memory allows

- [ ] `uv sync --all-packages --frozen && uv run ruff check . && SKIP_FLINK_TESTS=1 uv run pytest -q`
- [ ] Complete items 1 to 7 above, commit each separately.
- [ ] Default sink: `docker compose up --build`, a delay shows in `connection_risk` within about 10 s.
- [ ] `FWS_SINK=paimon-polaris` and `iceberg-polaris` with the Polaris profile: jobs reach RUNNING,
      DuckDB or Trino reads the tables through Polaris. Mark results here.
- [ ] CI result on the PR, including the Flink SQL logic tests.
- [ ] Retitle PR #1 to "WIP: flight-weather-streamhouse (sink switchable, awaiting table-format
      benchmark)" once the code matches (title was changed now only if the push step succeeded).

---

# Earlier status: paused before the table-format decision

Branch `zander`. The owner paused this to benchmark Paimon-with-Iceberg-metadata against native
Iceberg first. Everything below was run on an aarch64 Linux laptop (14.8 GB RAM) with rootless
Podman 5.8.6 and the standalone `docker-compose` v5.8.1 binary talking to Podman's socket
(`COMPOSE_BAKE=false`). Not run with Docker itself.

## What works end to end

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

## Tables (Paimon, database `streamhouse`)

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

## Not done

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
