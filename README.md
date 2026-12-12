# flight-weather-streamhouse

A laptop-sized streaming lakehouse that tells an airline which flights and which passengers' connections are at risk from the weather, built from Postgres change data capture, Kafka, Flink SQL, Paimon or Iceberg tables on an S3-compatible store, DuckDB and a small dashboard.

> **Status: work in progress, draft pull request.**
> The default path (Postgres to Flink CDC to Kafka to Flink SQL to Paimon with Iceberg metadata on RustFS, read by DuckDB) was run end to end once, on 2026-12-11, before the changes listed under "What is verified". Since then the project was renamed, the SQL was split to make the table format switchable, and TAF forecasts were added. **None of that has been run end to end yet**; only unit tests, static SQL checks and the Flink SQL logic tests (on GitHub Actions) cover it. The two Polaris sinks, the read-only users and the smoke test are written but have never been run. [STATUS.md](STATUS.md) has the exact list and a verification checklist. The table format is deliberately undecided: a separate benchmark, [paimon-iceberg-bench](https://github.com/juniorverli/paimon-iceberg-bench), is comparing the options.

## Why

Confluent's "River Air" flight-disruptions workshop ([workshop.md](https://github.com/confluentinc/quickstart-streamhouse/blob/master/docs/flight-disruptions/workshop.md)) shows how a streaming pipeline can combine operational data and weather to find disrupted passengers. That idea is a good fit for a portfolio project, so this repository builds its own version from open-source parts that run on one laptop. No code or data is copied from the workshop. The airline ("Streamhouse Air"), its flights and its passengers are simulated; the weather is real (aviationweather.gov) or a clearly marked synthetic replay.

## Architecture

```mermaid
flowchart LR
    SIM[Simulator<br/>fws-sim] -->|SQL writes| PG[(Postgres 17<br/>flights, bookings,<br/>booking_segments)]
    PG -->|WAL| CDC[Flink CDC job<br/>fws-ingest-cdc]
    CDC --> K[(Kafka, compacted topics<br/>ops.flights, ops.bookings,<br/>ops.booking_segments)]
    WX[Weather poller<br/>fws-weather] -->|METAR, TAF| K2[(weather.observations<br/>weather.forecasts)]
    AWC[aviationweather.gov] -.->|live mode| WX
    K --> PROC[Flink SQL job<br/>fws-processing<br/>sql/processing/10_views.sql]
    K2 --> PROC
    PROC -->|FWS_SINK| LAKE[(Lakehouse tables on RustFS<br/>Paimon or Iceberg)]
    LAKE -.->|Iceberg metadata| DUCK[DuckDB iceberg_scan]
    DUCK --> DASH[Dashboard<br/>FastAPI :8000]
    POL[Apache Polaris<br/>optional] -.->|REST catalog| PROC
    POL -.-> DUCK
```

The three sinks differ only in how the tables are written and found; the Flink SQL business logic is the same file for all of them:

| `FWS_SINK` | Writer | Where readers find the tables | Status |
|---|---|---|---|
| `paimon-table-location` (default) | Paimon, Iceberg metadata written next to each table | by path, `s3://warehouse/paimon/streamhouse.db/<table>`; no catalog service | verified before the latest changes |
| `paimon-polaris` | Paimon, Iceberg metadata published to Polaris (`metadata.iceberg.storage = rest-catalog`) | Polaris REST catalog, catalog `fws_paimon` | **unverified** |
| `iceberg-polaris` | native Iceberg (v2, upsert) through the Polaris REST catalog | Polaris REST catalog, catalog `fws_iceberg` | **unverified** |

## Components

| Component | Version | Role |
|---|---|---|
| Postgres | 17.10 (`postgres:17.10-alpine`) | operational database, logical replication |
| Apache Flink | 2.2.2 (`apache/flink:2.2.2-java17`) | CDC job and the SQL processing job (session cluster, 1 JobManager, 1 TaskManager) |
| Flink CDC Postgres connector | 3.7.0-2.2 | change data capture (Debezium embedded) |
| Flink Kafka connector | 5.1.0-2.2 | `upsert-kafka` sources and sinks |
| Apache Kafka | 4.2.2 (`apache/kafka`, KRaft, one node) | compacted topics between the two jobs |
| Apache Paimon | 2.1.1 (`paimon-flink-2.2`, `paimon-s3`) | default table format; `paimon-iceberg` jar only for the Polaris sinks |
| Apache Iceberg | 1.12.0 (`iceberg-flink-runtime-2.2`, `iceberg-aws-bundle`) | native Iceberg sink; jars only for the Polaris sinks |
| Hadoop client | 3.4.3 | classes Paimon needs on the Flink classpath, even for S3 |
| RustFS | 1.0.7 (`rustfs/rustfs`, Apache-2.0, multi-arch) | S3-compatible object store |
| Apache Polaris | 1.9.1 (`apache/polaris`, multi-arch), compose profile `polaris` | Iceberg REST catalog; the release used by the benchmark |
| DuckDB | 1.5.6 (pinned `>=1.5,<2`) | reads the tables through the `iceberg` and `httpfs` extensions |
| FastAPI + Uvicorn | 0.167.0 + 0.56.0 | dashboard backend; static page, no framework |
| Python / uv | 3.12 / 0.13.14 | services, tests, lock file |

Flink jars are downloaded from Maven Central during the image build and checked against the published SHA-1 files. The default image does not contain the Iceberg jars.

## Quickstart

You need Docker (or Podman with a compose provider), about 3 GB of free memory for the default stack (Flink dominates), and internet access for the first build. All ports are bound to `127.0.0.1`. Every credential in `compose.yaml` is a local-only default for a throwaway stack, marked as such.

```bash
# default sink, live weather
docker compose up --build
# or: offline, with a synthetic storm and forecast instead of the weather API
WEATHER_MODE=replay docker compose up --build

# open the dashboard (Flink UI is on :8081, RustFS console on :9001)
xdg-open http://127.0.0.1:8000

# make something happen: delay a flight by 90 minutes and watch the dashboard (about 6 s)
docker compose exec simulator fws-sim delay SH101 --minutes 90   # use a flight number from the dashboard
```

The three other sinks, and the read-only reader, through one helper:

```bash
scripts/up.sh paimon-polaris          # unverified; starts Polaris, builds the Flink image with the Iceberg jars
scripts/up.sh iceberg-polaris         # unverified
scripts/up.sh --readonly              # dashboard reads with a read-only object-store user (unverified)
```

`scripts/up.sh` only sets `FWS_SINK` and `COMPOSE_PROFILES` (and the dashboard's reader keys) before `docker compose up --build`. The Flink image is tagged per sink (`fws-flink:<sink>`), so switching sinks rebuilds only the jar layer. Tables from one sink are not migrated to another: use `docker compose down -v` between sinks.

Weather and replay settings: `WEATHER_MODE=live|replay`, `WEATHER_FORECASTS=on|off`. Live mode asks aviationweather.gov for METARs every 10 minutes and TAFs every 30, with one request per poll for all eight stations, a custom `User-Agent`, an on-disk cache and conditional requests.

## What the dashboard shows

One page at `http://127.0.0.1:8000`, refreshed every 5 seconds from DuckDB queries over the lakehouse tables:

- **Tiles:** open flights, flights at risk, HIGH and MEDIUM connections, passengers to rebook.
- **Flights at risk:** not yet departed and either cancelled, delayed 30 minutes or more, affected by weather at origin or destination (METAR), under a SEVERE forecast around departure or arrival (TAF), or carrying passengers with a HIGH-risk connection. Ordered by number of HIGH connections, then weather and forecast. Columns show origin and destination weather and the forecast for departure and arrival.
- **Passengers to rebook:** connections rated HIGH, loyalty tier first (gold, silver), with the reasons.
- **Weather:** the latest METAR per airport (risk, hazards, visibility, wind, ceiling) and the latest TAF summary per airport (worst forecast risk, hazards, issue and validity time).

### The risk rules

All business logic is in [`sql/processing/10_views.sql`](sql/processing/10_views.sql) and covered by 34 Flink SQL tests, 29 of them connection cases ([`tests/flink_sql/test_logic.py`](tests/flink_sql/test_logic.py)), executed against that same file in a stock Flink container.

- A **connection** is two consecutive segments of one booking. `expected_connection_min` is the gap between the inbound's estimated arrival and the outbound's estimated departure.
- **CLOSED:** the outbound has already left. **HIGH:** a leg is cancelled, or the expected connection is under 45 minutes, or SEVERE observed weather around either flight and under 90 minutes. **MEDIUM:** under 75 minutes, or SEVERE observed weather, or MODERATE observed weather and under 90 minutes, or **SEVERE forecast and under 90 minutes** (a forecast is less certain, so it counts one level lower than an observation). **LOW:** the rest.
- **Observed weather** comes from METARs, classified by the poller (`risk.py`: thunderstorm, freezing precipitation, fog, low visibility or ceiling, strong wind or gusts, with MODERATE and SEVERE thresholds). Origin weather only matters until the flight has departed, destination weather until it has landed.
- **Forecast** comes from TAFs. The poller classifies every forecast period with the same rules; TEMPO and PROB groups are capped at MODERATE because they are transient or uncertain. Flink SQL takes the worst period that overlaps one hour either side of the flight's estimated departure (origin) or arrival (destination). The thresholds are illustrative for a demo; they are not any airport's operating minima.

## Choosing the table format

The choice between Paimon with Iceberg metadata and native Iceberg is **not made yet**; the benchmark in [paimon-iceberg-bench](https://github.com/juniorverli/paimon-iceberg-bench) is meant to inform it. Until then `FWS_SINK` switches the sink without touching the business logic:

1. `sql/processing/00_sources.sql` declares the Kafka sources and the `forecast_periods` view.
2. `sql/processing/sinks/<FWS_SINK>.sql` declares catalog `lake`, database `streamhouse` and the five tables (`weather_latest`, `forecast_latest`, `flight_state`, `connection_risk`, `flight_impact`). A static test checks that the three sink files define identical columns, types and keys.
3. `sql/processing/10_views.sql` is the business logic and never mentions a sink.
4. `sql/processing/20_insert.sql` writes the views into `lake.streamhouse.*`.
5. The dashboard follows the same `FWS_SINK`: by path for the default sink, through the Polaris REST catalog for the others (it asks Polaris for each table's current metadata file, then `iceberg_scan`s it, the way the benchmark read the tables).

## Design decisions and trade-offs

**Flink CDC instead of Debezium plus Kafka Connect.** The Flink CDC Postgres connector runs Debezium embedded in a Flink job, so change capture is a few lines of Flink SQL in the cluster that already exists, with checkpoints giving the snapshot-to-WAL handover. That removes a Kafka Connect cluster and its connector configuration from a laptop stack. The price: capture shares the Flink job's lifecycle (no HA here, a JobManager restart loses the jobs and the one-shot submitters must be re-run), replication slots outlive a cancelled job, and several CDC sources in one TaskManager need distinct Debezium server names or they stall on JMX registration (already handled in `sql/ingest.sql`). The CDC job still writes to compacted Kafka topics, so the processing job is decoupled from Postgres and the topics could be fed by Debezium and Connect instead without touching it.

**Paimon with Iceberg metadata or native Iceberg, and why it is switchable.** Paimon is built for streaming upserts into primary-key tables (an LSM tree with compaction), which fits a changelog of flights and connections. Iceberg is what most query engines read. Paimon can write Iceberg metadata so Iceberg readers can open its tables, at a cost found during this project: primary-key tables only expose fully compacted files to Iceberg readers, so the default sink compacts on every checkpoint (`full-compaction.delta-commits = 1`, a deliberate freshness-for-write-cost trade, about 6 s from a Postgres change to a dashboard row on a laptop). Paimon numbers columns from field id 0, which DuckDB 2.0.1's iceberg extension rejects (1.4.4 and 1.5.x read it), so DuckDB is pinned below 2. Native Iceberg from Flink writes upserts as equality deletes and starts column ids at 1, but needs its own table maintenance, which Flink SQL does not provide. Which trade is better is a question for measurements, hence the switch and the separate benchmark. Note that one benchmark observation applies to sink 2: Polaris did not enforce read-only on the Paimon-managed Iceberg tables, so Paimon's tables should be treated as Paimon-owned.

**RustFS instead of MinIO.** The official `minio/minio` image could not be pulled from Docker Hub or Quay when this was built (access denied), the repository is archived and its last tag is `RELEASE.2025-10-15T17-29-55Z`; a from-source build worked but took about 4 minutes. RustFS (Apache-2.0) ships multi-arch images, passed health checks, and worked unmodified with Flink and Paimon (path-style S3) and with DuckDB's `httpfs`. RustFS is young: the project has not tested performance, large multipart uploads or, until the smoke run, its IAM users and policies. The read-only user script follows RustFS's documented admin API and is unverified.

**Catalog.** The default sink needs none: Iceberg metadata sits next to each Paimon table and readers use the table path, which is one less service on a laptop but no discovery, no access control and no atomic multi-table view. The Polaris sinks add a REST catalog (Apache Polaris 1.9.1, the release the benchmark used; the benchmark's smoke run had Polaris accept Paimon's Iceberg commits with Paimon 2.1.1, Flink 2.2.2 and RustFS 1.0.7, 16 commits, no failures). Polaris here uses in-memory persistence and static S3 credentials (`stsUnavailable`, no credential vending), and the Flink writer uses the bootstrap `root` principal, all acceptable for a local demo and nowhere else.

**Business logic as plain SQL over views.** `10_views.sql` reads only declared source tables and one view, so the same file runs in production and, over `VALUES` fixtures, in a batch Flink container in CI. The sink and source declarations around it can change without touching the rules.

**Replay mode.** Weather replay (`data/sample/metar_scenario.jsonl`, `taf_scenario.json`) is synthetic and marked as such in every record, so the demo and the tests do not depend on the weather actually being bad.

## Read-only access (unverified)

By default the dashboard uses the writer's S3 keys, although it only issues `SELECT`s. `scripts/up.sh --readonly` starts a one-shot job (`docker/rustfs/create-reader.sh`, compose profile `readonly`) that creates a RustFS policy `fws-warehouse-read` (list and get on bucket `warehouse`) and a user `fws-reader`, and points the dashboard at it. With a Polaris sink the dashboard also reads as the Polaris principal `fws_reader`, created by `docker/polaris/bootstrap.sh` with read-only grants. External DuckDB readers can use the same keys:

```sql
INSTALL httpfs; INSTALL iceberg; LOAD httpfs; LOAD iceberg;
CREATE SECRET (TYPE S3, KEY_ID 'fws-reader', SECRET 'fws-reader-secret-0001',
               ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);
SELECT * FROM iceberg_scan('s3://warehouse/paimon/streamhouse.db/flight_state') LIMIT 5;  -- default sink
```

None of this has been run; the checklist in STATUS.md lists what to confirm (the user can read but not write or delete; the dashboard still works).

## Limits

- Everything is a demo: one broker, one TaskManager, parallelism 1 (the joins rely on it to keep retraction pairs in order), no Flink high availability, no authentication on any service, local-only credentials.
- The simulated airline has 8 airports, a few dozen flights and a few hundred bookings. Nothing was measured beyond a run of a few minutes; behaviour after a Flink restore from a checkpoint is untested.
- Weather rules are illustrative, not operating minima. TAF handling reads each period's own stated conditions; a change group does not inherit wind or visibility from the prevailing group (the prevailing group is classified on its own). Vertical visibility (`vertVis`) is not used.
- Live weather was only run from the host, not inside the container, and the TAF poller has only been run against recorded responses and mocks.
- With a Polaris sink, restarting Polaris loses the table registrations (in-memory catalog); the data stays on RustFS.
- Rootless Podman works with a few quirks (fully qualified image names, a standalone compose binary); Docker proper has not been tried.

## Tests

```bash
uv sync --all-packages --frozen
uv run ruff check .
uv run pytest -q                      # everything; the Flink SQL tests need docker or podman
SKIP_FLINK_TESTS=1 uv run pytest -q   # pure Python only, no containers (about a second)
```

- **Unit tests** (simulator, weather parsing for METAR and TAF from recorded responses, risk rules, the poller with mocked HTTP, the dashboard queries on real DuckDB over Parquet, the Polaris client with a mocked catalog).
- **Static SQL checks** (`tests/test_sql_static.py`): statements parse, placeholders are known, every insert matches its sink columns, the three sink files agree, Kafka topics used by SQL are created by compose, Postgres columns match the CDC sources.
- **Flink SQL logic tests** (`tests/flink_sql/`): `10_views.sql` and the TAF `forecast_periods` view, run in a stock Flink container in batch mode over fixture rows. They run in GitHub Actions on every push.
- **Integration smoke test** (`tests/integration/`, marker `integration`): starts the stack, delays a flight and waits for the delay to appear in the Iceberg-read table. Skipped unless `FWS_INTEGRATION=1`; it has not been run yet.

CI (`.github/workflows/ci.yml`) runs `ruff check` and the full test suite except the integration test.

## Repository layout

```
compose.yaml                 the stack; profiles: polaris, readonly
scripts/up.sh                pick a sink and start the stack
docker/                      Flink image (jars per sink), Python image, Postgres schema, Polaris and RustFS init
sql/ingest.sql               job 1: Postgres -> Flink CDC -> Kafka
sql/processing/              job 2: sources, sinks/<mode>.sql, business-logic views, inserts
services/simulator|weather|dashboard   the three Python services (uv workspace)
data/sample/                 recorded METAR and TAF responses and the synthetic replay scenario
tests/                       SQL static checks, Flink SQL logic tests, integration smoke test
```

## Licence

MIT, see [LICENSE](LICENSE). Weather data from aviationweather.gov (NOAA/NWS) is public domain.
