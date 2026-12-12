# Research: real flight data, ClickHouse serving, new dashboard

Written 2026-12-12 on branch `zander`. Research only: no code changed, **no container was started**. Every claim below has a link to the documentation or to the probe that was run. What could not be checked is listed in the last section and marked **(unverified)** in the text.

All probes were light HTTP reads from the host, between 23:25 and 23:40 UTC on 2026-12-12 (night in Europe, evening in North America, so counts are low-traffic counts). No credentials were used. Requests sent, roughly: OpenSky 5 data requests plus 2 page fetches; Avinor about 10; adsb.lol 1; aviationweather.gov 2; GTFS-Realtime feeds about 20 in total.

## 0. Summary and verdicts

| Question | Verdict |
|---|---|
| Real flight source | **Avinor XmlFeed** (Norwegian airports): the only source found that is free, needs no key, is openly licensed, and carries scheduled time, new estimated time, actual time and cancellation. It does **not** cover Dublin or the hubs the project uses today (LHR, AMS, FRA, CDG, MAD, ZRH, CPH, FCO). |
| Fallback | **OpenSky Network** (registered, OAuth2) for actual movements at any airport including Dublin. It has no schedule, so no honest delay or cancellation, and its licence forbids committing recorded samples. Second fallback for schedules at one hub: Schiphol Flight API (AMS), free but needs a key; terms not verified. |
| Dublin with real schedules | **Not possible for free** as far as I could find. No public Dublin Airport API exists; the live board is a web page. |
| ClickHouse ingesting changes from Kafka | **Feasible, but not from the current topics.** The Kafka engine silently drops tombstones (open issue since 2024), and `upsert-kafka` deletes are tombstones. Use a second topic per table in `debezium-json` format and a `ReplacingMergeTree(version, is_deleted)` target. |
| ClickHouse reading the lake | **Feasible with caveats, unverified end to end.** Iceberg v2 position and equality deletes are read (equality deletes since 25.8). REST catalog (Polaris) works per the docs, but there are open bugs with static S3 keys and path handling. Reading Paimon's own format is experimental and restricted. Safest path: Iceberg engine by table path, as DuckDB does today. |
| Is ClickHouse justified by volume (flights project) | **No. It would be decoration.** Real flight data is on the order of 10^3 movements per airport per day. See section 7. |
| Memory | ClickHouse's own docs advise against Kafka and S3 integrations below 16 GiB of RAM. Budget 1.5 to 2 GiB and measure. |

## 1. Real flight sources

### 1.1 What was probed

**OpenSky Network** ([REST docs](https://openskynetwork.github.io/opensky-api/rest.html), [index](https://openskynetwork.github.io/opensky-api/index.html))

- Anonymous access works. `GET /api/states/all` with a box around Dublin returned HTTP 200 and 17 fields per state vector, with `X-Rate-Limit-Remaining: 399`.
- `GET /api/flights/arrival?airport=EIDW&begin&end` (2-hour window ending now) returned 200 with **7 arrivals**; `/flights/departure` returned **12 departures**, of which 7 had no arrival airport yet (still airborne, `lastSeen` = request time). Arrival records carry `icao24`, `firstSeen`, `lastSeen`, `estDepartureAirport`, `estArrivalAirport`, `callsign` and distance-to-airport fields. The newest arrival's `lastSeen` was 22:51 UTC against a request at 23:26. I have no ground truth for Dublin traffic, so **completeness is unknown**.
- The docs say arrivals "are updated by a batch process at night", yet a window ending now returned recent flights. The probe contradicts the docs for the live window; I do not know which is current practice.
- Anonymous request for a window yesterday: HTTP 403 `You cannot access historical flights`.
- Europe-wide state vectors (lat 35 to 62, lon -11 to 30): **634 states** (563 airborne, 71 on ground) at 23:30 UTC, one request.
- **Limits** (docs): credits are per bucket, with separate buckets for `/states`, `/tracks` and `/flights`. Anonymous 400 per day, standard registered user 4,000 per day, active feeder 8,000, licensed user 14,400 per hour. A `/flights/*` query for the live or last 24 hours costs **4 credits**, so anonymous gets about 100 flight queries per day and a registered user about 1,000. A `/states/all` box over 400 square degrees costs 4. Anonymous state vectors are limited to the latest, at 10 s resolution; authenticated users get up to 1 hour back at 5 s. Auth is OAuth2 client credentials only; basic auth is gone. 429 responses carry `X-Rate-Limit-Retry-After-Seconds`.
- **Licence and terms:** the docs call the live API one "for research and non-commercial purposes" and say to contact OpenSky for commercial live data; they also say the API "does not provide commercial flight data such as airport schedules, delays or similar". They add that OpenSky may block AWS and other hyperscaler IPs, which matters for CI or a cloud runner. The official terms page returned 403 to `curl`, so I read a 2022 Zenodo copy of the [General Terms of Use and Data License Agreement](https://zenodo.org/records/6325961/files/LICENSE.txt?download=1): licence solely for non-profit research, non-profit education, commercial internal testing, or government; **section 3(iii) forbids distributing or making the data available to others**; publications must cite OpenSky and send it a copy or link; copies must be deleted when the research ends. That copy may be out of date. **Committing recorded OpenSky samples to a public repository conflicts with that clause as I read it. Treat OpenSky as "may not commit samples" unless OpenSky says otherwise in writing.**
- **Callsign to flight number:** the sample callsigns are `RYR50KK`, `RYR4YX`, `EIN7MR`. These are ICAO airline code plus an ATC callsign, not the commercial flight number (FR1234, EI123). There is no field mapping them to flight numbers. Mapping is unreliable and needs a separate database; **(unverified)** how often it works for Ryanair, Aer Lingus and others.

**adsb.lol** ([API terms](https://www.adsb.lol/docs/open-data/api/), [historical data](https://www.adsb.lol/docs/open-data/historical/))

- Anonymous `GET https://api.adsb.lol/v2/point/53.42/-6.27/25` returned 200 with live aircraft (hex, flight/callsign, registration `r`, type `t`, altitude or `"ground"`, position). Licence **ODbL 1.0**. Limits: no key 500 requests per day per IP; free key 1,000 per day; feeders 7,200 per day.
- Daily archive of the whole sky as GitHub releases ([globe_history](https://github.com/adsblol/globe_history)), ODbL 1.0 "use it freely, just keep it open". ODbL allows redistribution of a derived database under the same licence with attribution, so **small recorded samples could be committed** (share-alike applies to the database). I did not check ODbL details against this repository's MIT licence **(unverified)**; data and code can carry different licences.
- No airport arrivals or departures endpoint. Movements would have to be derived from position polls near the airport (ground to airborne and back). No schedule.

**Avinor XmlFeed** ([partner page](https://partner.avinor.no/en/services/flight-data/), [parameter docs](https://xwiki.avinor.no/x/f4D4D), [data.norge.no listing](https://data.norge.no/en/datasets/fe9c6b0d-5eae-3d87-a267-3f455dfff3ba), [NLOD](https://spdx.org/licenses/NLOD-1.0.html))

- `GET https://asrv.avinor.no/XmlFeed/v1.0?airport=OSL&TimeFrom=24&TimeTo=24&direction=A` returned 200 without any key. `TimeFrom` is hours back (max 36), `TimeTo` hours ahead (max 744), `direction` A or D, optional `lastUpdate`. Covers the 43 Avinor airports; private airports are excluded.
- Fields per flight: `uniqueID`, `airline`, `flight_id` (commercial number, e.g. `SK1461`), `dom_int` (S, D or I), `schedule_time`, `arr_dep`, `airport` (the other end, IATA, including `DUB`, `LHR`, `AMS`, `FRA`, `CDG`), optional `via_airport`, `gate`, `check_in`, and `<status code="..." time="..."/>` with codes **A** arrived, **D** departed, **E** new estimated time, **C** cancelled, **N** new info (per the partner page).
- Measured for a window of 24 h back and 24 h ahead: OSL 406 arrivals and 409 departures, BGO 131 arrivals and 130 departures. Of 519 flights with a timed status, 379 were actual (A or D) and 64 were E with a time that differs from schedule; 61 of the 379 actual times were 15 minutes or more after schedule (maximum 104 min). Separately, 5 OSL flights had status C (cancelled, no time). So one ordinary winter day contains real delays and cancellations.
- **What the feed does not give:** only one end per record. The record at OSL for a flight from FRA has the arrival time at OSL, not the departure time at FRA. An international flight therefore has an arrival **or** a departure time, never both. The doc says status texts "can change without notice"; the meaning of the `D` time (off-block or airborne) is **(unverified)**.
- **Licence:** NLOD (listed as open on data.norge.no). The partner page requires the label "Flight data from Avinor" as a visible link to avinor.no next to the data, asks to be contacted for heavy load, and gives no support. NLOD allows copying and distribution with attribution, so **recorded samples can be committed** with that notice. Which NLOD version Avinor applies: **(unverified)**.
- Update granularity: from the data, a movement goes scheduled, then possibly one or more E (new time), then A or D. I expect 1 to 4 versions per movement; I did not watch a flight over time.

**Schiphol Flight API** ([best practices](https://developer.schiphol.nl/news-and-updates/api-best-practices.md), [terms pointer](https://developer.schiphol.nl/terms-and-conditions))

- `GET https://api.schiphol.nl/public-flights/flights` without credentials: HTTP 404, so I could not see the live API. The best-practices page lists a Public tier of **100 requests per minute**; auth is OAuth 2.0 with tokens valid 30 minutes. Registration is needed to get credentials. The field list (scheduled, estimated, actual, status) and the redistribution terms are in the developer docs and the Schiphol terms page, which I could not read in full: **(unverified)**.

**Others**

- **AviationStack:** [pricing page](https://aviationstack.com/product): free plan 100 requests per month, historical flights only on paid plans. Not usable for a streaming demo.
- **AeroDataBox:** sold through API marketplaces; one [third-party tutorial](https://api.market/blog/aedbx/aerodatabox/aerodatabox-flight-data-api-tutorial) lists a free Basic plan of about 400 units with a flight lookup costing 2 units. Fields and terms **(unverified)**; 400 units is too small for polling.
- **Eurocontrol:** the [Aviation Data Repository for Research](https://www.eurocontrol.int/dashboard/aviation-data-research) is free after registration, for R&D only, no sharing or distribution, credit required ([terms PDF](https://www.eurocontrol.int/sites/default/files/2025-04/eurocontrol-aviation-data-repository-research-terms-of-use.pdf)). Historical flight-plan files, not a live feed. The Demand Data Repository is restricted to ANSPs and airlines. **Not usable** for live data or committed samples.
- **Dublin Airport:** no public API found. Its [flight board](https://dublinairport.com/flight-information/the-loop) is a web display built on airline-supplied data; scraping it is not covered by any licence I found.
- **Finavia (Helsinki), Swedavia (Stockholm):** known to offer airport flight APIs; **not checked** here.

### 1.2 Comparison

| | Avinor XmlFeed | OpenSky (registered) | adsb.lol | Schiphol API |
|---|---|---|---|---|
| Key needed | no | account, OAuth2 | no (optional key) | yes |
| Airports | 43 Norwegian | any, by position | any, by position | AMS only |
| Scheduled time | yes | no | no | yes (per docs, unverified) |
| Estimated / actual | yes (E, A, D) | actual only (first/last seen) | no | yes (unverified) |
| Cancellation | yes (C) | cannot be seen | cannot be seen | yes (unverified) |
| Commercial flight number | yes | no, ATC callsign | no, callsign | yes |
| Limits | "heavy load: contact us" | 4,000 credits/day, flights query 4 credits | 500 to 7,200 requests/day | 100 requests/min |
| Licence | NLOD, attribution | non-commercial, no redistribution | ODbL | Schiphol terms (unverified) |
| Commit replay samples | yes, with attribution | **no** (as read) | yes under ODbL | unknown |

### 1.3 Recommendation

1. **Recommended: Avinor XmlFeed.** It is the only free source that makes delays and cancellations real instead of inferred, needs no secret in a public portfolio repository, and its licence allows recorded replay samples in the repository. The price is the airport set: **Norwegian airports, not Dublin and the current hubs.** A realistic hub design: OSL as the connecting hub, with BGO, TRD, SVG, TOS and BOO as spokes. aviationweather.gov returns METAR and TAF for ENGM, ENBR, ENVA, ENZV, ENTC, ENBO (probe, 2 requests), so the weather side works unchanged apart from the station list. Dublin, FRA, LHR and others still appear as real origins and destinations of OSL flights, just without their own timeline.
2. **Fallback:** keep the current airports and use **OpenSky** movements (registered account) for actual departures and arrivals, labelled "actual only". Then delay and cancellation cannot be computed (section 2), replay samples must be synthetic or locally recorded and not committed, and the callsign mapping is a project of its own. For one real hub with schedules, add **Schiphol** if its terms allow.

**Decision for the owner:** Dublin plus hubs with only actual movements, or Norwegian airports with full real schedules. I recommend the second.

## 2. Honest delays and cancellations

**With Avinor:**

| Quantity | Derived as | Real? |
|---|---|---|
| Scheduled time | `schedule_time` | real |
| Estimated time | `status code="E" time` | real, as published by Avinor |
| Actual time | `status code="A"/"D" time` | real (exact meaning of the timestamp unverified) |
| Delay minutes | estimated or actual minus scheduled, at the airport the record belongs to | real, computed |
| Cancellation | `status code="C"` | real |
| Gate, check-in | `gate`, `check_in` | real |
| Time at the other end of the leg | not in the feed | **unknown, store NULL, do not synthesise** |
| Aircraft type, seat capacity | not in the feed | not available; if needed it is a labelled assumption |

Consequence for the data model: a record is a **movement at an airport** (arrival or departure), not a flight with both times. The current `flights` table and `10_views.sql` assume both `sched_dep`/`est_dep` and `sched_arr`/`est_arr` and use origin and destination weather. Connection logic needs only the inbound arrival time at the hub and the outbound departure time at the hub, which the feed provides, so the rules survive, but the inputs become nullable and origin-weather rules for inbound flights lose their time anchor.

**With ADS-B only (OpenSky or adsb.lol):** there is no schedule, so no delay in the airline sense and no way to see a cancelled flight (a flight that never appears is indistinguishable from one that was never planned). What can honestly be derived: observed movements per hour against a rolling baseline of the same airport (a capacity-drop indicator), time on the ground before take-off, holding patterns and go-arounds, diversions. These are weather-impact indicators, not delays, and must be named that way.

**What stays synthetic regardless:** bookings, passengers, names, loyalty tiers, seat counts, any passenger-level connection. Label them as such (section 5).

## 3. ClickHouse: version, ingestion of change events

### 3.1 Version and image

- Latest stable at probe time: **26.11.18.10** ([releases](https://github.com/ClickHouse/ClickHouse/releases)). Latest LTS: **26.8.63.7** (`v26.8.63.7-lts`, published 2026-12-12).
- Docker Hub `clickhouse/clickhouse-server` has **amd64 and arm64** for both `26.11.18.10` (arm64 274 MB) and `26.8.63.7` (arm64 263 MB), plus `-alpine` variants ([tags](https://hub.docker.com/r/clickhouse/clickhouse-server/tags), checked through the Docker Hub API).
- **Recommendation: `26.8.63.7` (LTS).** It is newer than 25.8, where equality-delete reading starts, and it is the version a long-lived portfolio repo can stay on. Per the [REST catalog guide](https://clickhouse.com/docs/use-cases/data-lake/rest-catalog.md) the DataLakeCatalog database is enabled by default only from 26.12, so on 26.8 the setup needs `SET allow_database_iceberg = 1;`.

### 3.2 The tombstone problem (decides the pattern)

The CDC job writes `upsert-kafka` topics (`sql/ingest.sql`): key JSON plus full-row JSON value, deletes as **null-value tombstones**.

- ClickHouse's Kafka engine ignores messages without a value. The question has been open since 2024 as [ClickHouse #68460](https://github.com/ClickHouse/ClickHouse/issues/68460); a maintainer says empty messages are read as "valid 0-row data blocks" for JSONEachRow, and the reporter says `RawBLOB` and `JSONAsString` also fail to capture them. ClickHouse Cloud's ClickPipes handles tombstones, the open-source engine does not (see [#122774](https://github.com/ClickHouse/ClickHouse/issues/122774), docs for ClickPipes only).
- So reading `ops.*` directly gives correct inserts and updates, **silently wrong deletes**.

### 3.3 Recommended pattern: second topic in Debezium JSON, ReplacingMergeTree with version and is_deleted

1. In Flink add, next to each `upsert-kafka` sink, a plain `kafka` sink with `'format' = 'debezium-json'` (and `debezium-json.timestamp-format.standard = 'ISO-8601'`). Flink [documents](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/table/formats/debezium/) that it "encodes UPDATE_BEFORE and UPDATE_AFTER as DELETE and INSERT Debezium messages", so every update arrives as a delete of the old row followed by an insert of the new row, and a real delete arrives as one delete message. No null payloads.
2. ClickHouse: `ENGINE = Kafka` table with `kafka_format = 'JSONAsString'` (one raw string column), `kafka_num_consumers = 1`, `kafka_flush_interval_ms = 1000` (default is 7,500 per the [Kafka engine docs](https://clickhouse.com/docs/engines/table-engines/integrations/kafka.md)), `kafka_max_block_size` small, and `kafka_handle_error_mode = 'stream'` so unparsable messages land in `_error` instead of stopping the consumer.
3. A materialized view reads the Kafka table, parses with `JSONExtract*`, takes `before` when `op = 'd'` and `after` otherwise, and writes into a target table:

```sql
CREATE TABLE flights_state (
  flight_id String, /* ... columns ... */,
  _ver UInt64, _deleted UInt8
) ENGINE = ReplacingMergeTree(_ver, _deleted) ORDER BY flight_id;
-- MV: _ver = _offset (Kafka virtual column), _deleted = (op = 'd')
```

4. Version column: use the Kafka virtual column `_offset` (listed in the Kafka docs), not `updated_at` and not `_timestamp`. Reason: the delete and insert of one update are produced back to back and can share a millisecond; with equal versions ClickHouse keeps the last inserted row, which is not a guarantee I want to depend on. `_offset` is strictly increasing per partition and Flink keys records to a fixed partition, so one key's history is ordered. Use one partition per topic or rely on key partitioning. Duplicates after a Flink restart (at-least-once) are harmless because the same key and offset order resolve identically.
5. `is_deleted` requires `ver`; by default the delete row is kept so that late lower-version rows cannot resurrect it; removing delete rows needs the **experimental** `allow_experimental_replacing_merge_with_cleanup` and `OPTIMIZE ... FINAL CLEANUP` ([ReplacingMergeTree docs](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree.md)); the [guide](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree.md) recommends this pattern for tables with under 10 percent deletes. For a demo with a retention window, a `TTL` on the event time is simpler than cleanup.

**What ClickHouse should read:** the dashboard needs `connection_risk`, `flight_state`, `flight_impact`, `weather_latest`, `forecast_latest`, which exist only as Flink SQL results and are written only to the lake. Recomputing the risk rules in ClickHouse SQL would duplicate the business logic. So the Flink **processing** job should also write those derived tables to Kafka as `debezium-json` topics (`serving.*`), and ClickHouse ingests those. The raw `ops.*` change stream is then needed only if the dashboard shows raw rows. Derived tables retract and re-insert often, which is exactly what the delete-plus-insert encoding and versioning handle. **(unverified: the Flink streaming plan with the extra sinks has never run; the existing one is itself unrun since the rename.)**

### 3.4 Querying before merges

- Merges run in the background at unpredictable times, so a plain `SELECT` can return old versions and deleted rows. Use `FINAL`: it applies deduplication and drops deleted rows at query time ([guide](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree.md)).
- Cost per the guide: a small overhead; without a key column in `WHERE`, `PREWHERE` is not used with `FINAL`; partitioning with `do_not_merge_across_partitions_select_final = 1` lets partitions be deduplicated independently and in parallel, but only if the partition key never changes for a row. For tables of thousands of rows (section 7), none of this matters: do not partition, use `FINAL` everywhere, and wrap it in views (`CREATE VIEW flights_current AS SELECT ... FROM flights_state FINAL`) so the dashboard cannot forget it.
- For the largest table, `argMax(col, _ver) ... GROUP BY key HAVING argMax(_deleted, _ver) = 0` is an alternative that avoids `FINAL`; not needed here.

### 3.5 Memory on a 2 to 3 GiB node

- ClickHouse's [low-memory tips](https://clickhouse.com/docs/guides/oss/best-practices/tips#using-less-than-16gb-of-ram): recommended RAM is 32 GB or more; below 16 GB expect memory exceptions with default settings; as low as 2 GB works with tuning and "can only ingest at a low rate"; and **"We do not recommend using S3 or Kafka integrations on low-memory machines because they require significant memory for buffers."** This project needs both. It is a real risk, not a footnote.
- Settings the same page and the settings reference point to: mark cache lower in `config.xml` (default is [5 GiB as an upper bound](https://clickhouse.com/docs/reference/settings/server-settings/settings/mark-cache#mark_cache_size); the tips say it can go down to about 500 MB but not zero), query threads 1 (`max_threads`), `max_block_size` 8192, `max_download_threads` 1, `input_format_parallel_parsing` and `output_format_parallel_formatting` 0, disable `metric_log`, `trace_log`, `text_log` and `asynchronous_metric_log`. Further candidates from the settings reference: `background_pool_size` (default 16), `uncompressed_cache_size` (default 0, keep it), `iceberg_metadata_files_cache_size` (default 128 MiB), `max_server_memory_usage_to_ram_ratio` (default 0.9; inside a container the cgroup limit is used per the [docs](https://clickhouse.com/docs/reference/settings/server-settings/settings/max-server-memory-usage#max_server_memory_usage_to_ram_ratio)). Plus one Kafka consumer per table, a few tables.
- Suggested starting budget: container limit 2 GiB, `max_server_memory_usage_to_ram_ratio` 0.8, mark cache 512 MiB, `max_memory_usage` per query 1 GiB. **None of these numbers was measured**; the first run must record resident memory (`MemoryResident` in `system.asynchronous_metrics`, `docker stats`) at idle, under ingestion and during an Iceberg query. The stack already needs about 3 GB (STATUS.md); ClickHouse adds 1 to 2 GB, so the laptop total goes to roughly 4.5 to 5 GB.

## 4. ClickHouse reading the lake

### 4.1 What is supported (per docs)

- **Iceberg engine and table function** ([engine docs](https://clickhouse.com/docs/engines/table-engines/integrations/iceberg.md)): `IcebergS3(url, key, secret)` (also the `iceberg()` function), Parquet data files, time travel by timestamp or snapshot id, schema evolution (add, drop, reorder; int to long; float to double), partition pruning behind `use_iceberg_partition_pruning`.
- **Deletes:** the docs state ClickHouse reads **position deletes, equality deletes ("supported from version 25.8+") and deletion vectors** (v3). Flink's native Iceberg upsert writes equality deletes, so on 26.8 this is covered by the docs. One open bug is relevant in principle: [#130074](https://github.com/ClickHouse/ClickHouse/pull/130074) (an open pull request) fixes equality-delete files whose Parquet column name differs from the Iceberg name (sanitised names such as `Breed_x20Name`), failing with `NOT_FOUND_COLUMN_IN_BLOCK` on 26.8 to 26.10. Our column names are plain snake_case, so it should not apply. **(unverified: not tested with Flink-written deletes.)**
- **Metadata location:** with no catalog, ClickHouse lists `metadata/` and uses the highest-version `v<N>.metadata.json`, or the version hint if `iceberg_use_version_hint` is set. Paimon's `table-location` mode writes `vN.metadata.json` and `version-hint.text` (STATUS.md), which matches.
- **REST catalog (Polaris):** `CREATE DATABASE ... ENGINE = DataLakeCatalog('http://polaris:8181/api/catalog/v1') SETTINGS catalog_type = 'rest', warehouse = '<polaris catalog>', catalog_credential = '<client-id>:<secret>', oauth_server_uri = '.../oauth/tokens', auth_scope = 'PRINCIPAL_ROLE:ALL', storage_endpoint = 'http://rustfs:9000/warehouse'` ([Polaris guide](https://clickhouse.com/docs/use-cases/data-lake/polaris-catalog.md), [DataLakeCatalog settings](https://clickhouse.com/docs/engines/database-engines/datalakecatalog.md)). The guide says it needs ClickHouse 26.1 or newer. Tables are addressed as `` `namespace.table` ``. The settings list has `vended_credentials`, `aws_access_key_id` and `aws_secret_access_key` for non-vended access, and `force_add_bucket` "for catalogs that hand back paths without the bucket ... (Polaris-style paths)".
- **S3-compatible, path-style:** the guide's example uses a `storage_endpoint` pointing at an object store host with the bucket in the path. I found no explicit statement about path-style versus virtual-host style; a host name like `rustfs:9000` is not DNS-wildcardable, so path style is what would happen. **(unverified against RustFS.)**

### 4.2 Known problems that touch this setup

All are open GitHub issues at probe time:

- [#105166](https://github.com/ClickHouse/ClickHouse/issues/105166): `DataLakeCatalog` with a REST catalog **ignores `vended_credentials = false`** and the configured static keys; it still sends `X-Iceberg-Access-Delegation: vended-credentials` and uses the (empty) credentials the catalog returns, then gets 403 from S3. That report used Lakekeeper and Ceph, not Polaris. Our Polaris runs with static S3 credentials and `stsUnavailable` (README), which is the same situation. A search-result summary of the [Polaris S3 docs](https://polaris.apache.org/releases/1.7.0/configuration/configuring-polaris-for-production/configuring-aws-s3-cloud-storage-specific/) says that with STS unavailable the client must omit that header (I did not open that page: **unverified**). **This is the most likely failure of the catalog path.**
- [#93283](https://github.com/ClickHouse/ClickHouse/issues/93283): with Polaris and vended credentials, the table path is duplicated in the S3 key (404). `force_add_bucket` exists but I do not know whether it addresses this.
- [#131831](https://github.com/ClickHouse/ClickHouse/pull/131831): an open pull request to use `s3.endpoint` from the catalog config; until merged, `storage_endpoint` must be set explicitly.
- [#138496](https://github.com/ClickHouse/ClickHouse/issues/138496): every query downloads and parses `metadata.json` again although the catalog response already contains it. Minor cost for small tables.

### 4.3 Paimon tables read natively?

The [Paimon engine](https://clickhouse.com/docs/engines/table-engines/integrations/paimon.md) is **read-only and gated behind `enable_paimon_storage_engine` (off by default)**. For primary-key tables "merge-on-read is not implemented": a bucket is read only if all its files are above level 0, in one level and without retract rows; "reading any other bucket throws", and a full compaction in Paimon makes it readable. Deletion vectors are not applied and snapshots containing them throw. The project's default sink compacts on every checkpoint, which targets exactly this state, but a read between a commit and its compaction can still throw. Paimon's own REST catalog support in ClickHouse is a separate experimental setting (`enable_database_paimon_rest_catalog`) and is a different protocol from Polaris. **Verdict: possible in principle, experimental, brittle. Do not build on it.**

### 4.4 Verdict for the history path

| Path | Feasible | Main risk |
|---|---|---|
| Iceberg engine by table path (`s3://warehouse/paimon/streamhouse.db/<table>`, Paimon's Iceberg metadata, or the native Iceberg tables) | **yes, most likely** | Paimon field ids start at 0 (DuckDB 2.0.1 rejects them, STATUS.md); whether ClickHouse accepts them is **unverified**. Native Iceberg ids start at 1. |
| `DataLakeCatalog` against Polaris | **maybe** | #105166 with static keys and `stsUnavailable`; #93283 path duplication. Workaround if it fails: keep Polaris for Flink writes, read by path in ClickHouse using the metadata location the dashboard already looks up. |
| Native Paimon engine | not recommended | experimental, compaction restrictions |

Equality-delete tables from Flink's Iceberg sink are read correctly per the docs, but Flink does not compact them (README), so equality-delete files accumulate and reads get slower. Not measured.

## 5. Synthetic bookings over real flights, and labelling

Owner decision: keep synthetic bookings and passengers (design 1). The alternative, dropping the passenger layer and showing weather disruption and forecast quality per flight and airport, was not chosen. Its downsides noted here for the record: it throws away the connection-risk rules, their 34 Flink SQL logic tests and the rebooking story that makes the demo concrete, and the real feed gives only 1 to 4 updates per movement, so the CDC story would rest on few events.

### 5.1 Generator design

- **Pure function, deterministic:** `generate_bookings(movements, seed, params) -> bookings, segments`, no I/O, `random.Random(seed)` derived from `(global_seed, service_date, hub)`. Booking and passenger ids are hashes of the seed and the chosen movement keys, so the same input always yields the same rows. Writing uses `INSERT ... ON CONFLICT DO NOTHING`; a restarted poller does not duplicate anything.
- **Real connections at hubs:** take the real **arrival** movements at hub H and the real **departure** movements at H from the feed. Candidate connections are pairs (inbound, outbound) where scheduled gap is between a minimum connect time (45 to 60 min, a parameter) and about 3 hours, the outbound does not return to the inbound's origin, and `dom_int` is consistent with the pair. Weight by a plausibility score: same airline first, then a small boost for pairs that are plausible onward routings; the weights are assumptions and are listed as such. A booking is a chain of 1 to 3 segments built from these pairs; single-segment bookings need no connection. Bookings that fly into or out of the hub use the real "other end" airport from the feed as the origin or destination label, with its time unknown.
- **Volume:** passengers per movement are a synthetic assumption (load factor times a seat-count class), because the feed has no aircraft type. Make these parameters in one file, with the share of connecting bookings as an explicit knob; do not quote real-world percentages without a source.
- **Timing:** bookings for a movement are created when it first appears in the feed with a `created_at` in the past (a booking horizon), and are immutable afterwards except for deliberate demo events. Movements already departed at poll time get no new bookings.
- **Replay mode:** record feed snapshots to `data/sample/` (Avinor allows it with attribution). A replay player writes them into Postgres in time order at accelerated speed through the same upsert path as live; since the generator is deterministic, a replay run is bit-for-bit repeatable, which also gives stable test fixtures. Keep the existing synthetic weather replay and mark the snapshot with its recording date.

### 5.2 Data model changes this implies

- `flights` becomes movement based: `flight_id` (airline + number + date + airport + direction), `airport`, `direction`, `other_airport`, `sched_time`, `est_time`, `actual_time`, `status`, `gate`, `data_origin`, `source_fetched_at`, nullable far-end times. `10_views.sql` and the sink DDL change with it (the static tests check that all three sink files agree, so they must change together).
- A `data_origin` column on `flights` (`AVINOR`, `REPLAY`), and on `bookings` (`SYNTHETIC`, always), carried through Kafka, Flink, ClickHouse and the dashboard.

### 5.3 Labelling in the README and the dashboard

Add a short "What is real, what is not" table near the top of the README, before the architecture:

| Data | Origin | Label |
|---|---|---|
| Flight schedules, estimated and actual times, cancellations, gates | Avinor XmlFeed, NLOD licence | **Real** ("Flight data from Avinor" with link) |
| Weather observations and forecasts | aviationweather.gov METAR/TAF | **Real** (public domain) |
| Passengers, names, loyalty tiers, bookings, itineraries | `fws-sim` generator, seeded | **Synthetic**, invented; no real person |
| Seat counts and load factors | generator parameters | **Assumption** |
| Replay data | recorded Avinor snapshot, or synthetic weather scenario | **Recorded** or **Synthetic**, with date |
| Risk ratings (HIGH, MEDIUM, LOW) | rules in `10_views.sql` | **Derived**, illustrative thresholds |

On the dashboard: a permanent one-line footer ("Flights and weather are real. Passengers and bookings are synthetic."), a `SYNTHETIC` badge on the passenger panel, and the Avinor attribution link next to flight data. Passenger ids prefixed `SYN-`, so a screenshot cannot be mistaken for real data. The PR description and the portfolio page should say the same in one sentence.

## 6. Proposed target architecture

```mermaid
flowchart LR
    AV[Avinor XmlFeed<br/>live] -->|poll| FP[Flight poller<br/>fws-flights]
    SNAP[Recorded snapshots<br/>data/sample] -.->|replay mode| FP
    FP -->|upsert real movements| PG[(Postgres 17<br/>flights, bookings,<br/>booking_segments)]
    GEN[Booking generator<br/>seeded, synthetic] -->|insert| PG
    FP --> GEN

    AWC[aviationweather.gov] -->|METAR, TAF| WX[Weather poller]
    WX --> KW[(Kafka<br/>weather.*)]

    PG -->|WAL| CDC[Flink CDC job]
    CDC --> KO[(Kafka compacted<br/>ops.*)]
    KO --> PROC[Flink SQL job<br/>risk rules]
    KW --> PROC
    PROC -->|FWS_SINK| LAKE[(Lakehouse on RustFS<br/>Paimon or Iceberg)]
    PROC -->|debezium-json| KS[(Kafka<br/>serving.*)]
    KS -->|Kafka engine + MV| CHF[(ClickHouse<br/>ReplacingMergeTree<br/>fresh state)]
    LAKE -->|Iceberg engine<br/>by path or via Polaris| CHH[ClickHouse<br/>history queries]
    POL[Polaris REST catalog] -.-> LAKE
    POL -.-> CHH
    CHF --- CH[ClickHouse single node]
    CHH --- CH
    CH -->|HTTP| DASH[Dashboard<br/>FastAPI]
    DASH --> UI[Browser]
```

Notes on the design:

- Two paths into ClickHouse by purpose: the **fresh** path carries current state of derived tables (seconds); the **history** path reads the lake for trends (minutes, whatever the Flink checkpoint and Paimon compaction give). The dashboard merges them: fresh state for the live board, lake queries for "how many flights were HIGH risk over the last N days".
- The raw `ops.*` topics stay for Flink. ClickHouse never reads them (tombstones, section 3.2).
- DuckDB remains useful for ad-hoc reads and as a second reader that proves the tables are open, but is no longer the dashboard backend.

## 7. Is ClickHouse justified by volume?

**For the flights project as designed: no. It would be decoration.** Numbers:

- Avinor, one 48-hour window: OSL 815 movements, BGO 261 (section 1.1). That is a few hundred per airport per day. Even eight Avinor airports, three status changes per movement and a year of history stay in the low millions of rows; the current in-memory dashboard queries over a few dozen flights.
- Synthetic bookings are as many as the generator creates; that is a parameter, not a data source, and inflating it to justify ClickHouse would be dishonest.
- Weather: 8 stations, one METAR per 10 minutes and one TAF per 30.
- Postgres alone (the CDC source) or DuckDB over the lake would serve every dashboard query in milliseconds at this size.

**Honest justifications that remain:** (a) it is a portfolio project meant to show the pattern: Kafka to ClickHouse with correct update and delete handling, and a query engine reading the open lake; (b) low-latency serving separated from the lakehouse, which matters at larger scale. Say so in the README ("ClickHouse is used as the serving layer to demonstrate the pattern; at this data volume Postgres or DuckDB would also suffice"). That sentence will land better with a reader than a claimed need.

**Where real volume exists:** ADS-B position data. One Europe-wide state-vector request returned 634 states at night; at 4 credits per request and 4,000 credits per day a registered OpenSky user gets about 1,000 such polls per day, so on the order of 10^5 to 10^6 rows per day (daytime count not measured). That is also where ClickHouse fits naturally (append-only time series, spatial and time aggregations). But OpenSky's licence forbids committing samples, and its terms are non-commercial, so this is an optional extra "flight tracks near airports" panel, not the foundation.

## 8. Changes to the repository, in order

**Can be written and tested without containers** (pure Python, static SQL checks, Flink SQL logic tests on GitHub Actions, optionally `clickhouse-local`):

1. Decide the airport set (owner). Update `AIRPORTS`, weather station list, risk-rule fixtures.
2. Schema: `docker/postgres/init.sql` movement-based `flights`, `data_origin`. Update `sql/ingest.sql`, `sql/processing/00_sources.sql`, `sinks/*.sql`, `10_views.sql` and the static tests together; Flink SQL logic tests run in CI.
3. Avinor client and parser (`fws-flights`): XML to movement records, state-diff against the last poll, upsert only on change. Unit tests on a recorded response committed under `data/sample/` with the NLOD attribution (needs one more probe to record it; this research did not commit any).
4. Booking generator (pure) and its tests: determinism, MCT bounds, no return to origin, ids stable, connection share within the configured knob.
5. Replay player over recorded snapshots; wire into the simulator CLI (`delay`, `cancel` demo commands stay as labelled overrides).
6. ClickHouse DDL files: Kafka tables, materialized views, `ReplacingMergeTree` targets, `*_current` views. Static parse check; the view and merge logic can be tested with `clickhouse-local` if the owner accepts installing the binary (a binary, not a container; arm64 availability **(unverified)**). The Kafka engine itself cannot be tested this way.
7. Flink: `debezium-json` sinks for the derived tables. Batch logic tests cover the views; the streaming plan cannot be checked without the cluster.
8. Dashboard: new queries against ClickHouse (HTTP client), redesigned page, labelling footer. Unit tests with a fake client; real queries need ClickHouse.
9. README: "What is real, what is not", architecture, honest ClickHouse paragraph. STATUS.md checklist additions.

**Needs the machine** (containers, after the benchmark):

10. Compose: ClickHouse 26.8 service with the low-memory config and a memory limit, Kafka topic creation for `serving.*`, init SQL.
11. End to end: Avinor live poll from inside the container, CDC to Kafka to Flink to `serving.*` to ClickHouse; check delete and update handling with a real delete; freshness in seconds.
12. Lake reading from ClickHouse: by path first (RustFS path style, Paimon field id 0), then Polaris `DataLakeCatalog` (#105166 test), equality deletes with the native Iceberg sink.
13. Memory measurements at idle, ingest and query; decide the final memory limit.
14. Update STATUS.md with what actually ran.

## 9. Considered and dropped: public transit (GTFS-Realtime)

Considered as a replacement subject and dropped by the owner. Reasons recorded: the feeds are polled snapshots, not streams, so Flink, Kafka and CDC would have little to do, and there is no passenger layer. Probes, for the record: GTFS-Realtime protobuf feeds from MBTA, TTC, HSL and Entur needed no key (about 0.3 to 0.8 s per fetch; trip updates 0.28 MB for HSL, 0.63 to 0.66 MB for TTC and MBTA, 5.2 MB for Entur; MBTA's `Last-Modified` changed every 12 s in three probes). The Irish National Transport Authority feed needs a free key (HTTP 401 without it) and its [fair usage policy](https://developer.nationaltransport.ie/usagepolicy) allows one call per 60 s per token, CC BY 4.0 with attribution. MBTA also publishes prepared historical performance data as Parquet ([LAMP](https://performancedata.mbta.com/)). No Dublin volumes were measured because that needs a key.

## 10. What I could not verify

- OpenSky's current official terms (the page returned 403 to `curl`); the 2022 copy says no redistribution. Completeness of OpenSky arrivals and departures for Dublin (no ground truth). Whether the nightly-batch statement for `/flights/arrival` is still true.
- Avinor: NLOD version; meaning of the `D` and `A` timestamps; real update count per flight over time; behaviour of `lastUpdate`; whether the load I would generate is acceptable for a long-running poller (the partner page asks to be contacted for heavy load).
- Schiphol field list and redistribution terms; Finavia, Swedavia, AeroDataBox terms; whether any free Dublin schedule source exists beyond what I searched.
- ClickHouse: any claim about behaviour (JSONAsString plus MV extraction of Flink's Debezium envelope, ISO-8601 timestamp parsing, `_offset` ordering) comes from documentation and reasoning, **not from running it**. Equality deletes written by Flink's Iceberg sink; Paimon-written Iceberg metadata with field id 0; Polaris with static credentials; path-style access to RustFS; real memory use; `clickhouse-local` on arm64.
- Whether the stack's existing streaming plan works at all after the rename and the forecast changes (STATUS.md says it has not been run).

## 11. Decisions the owner must make

1. **Airport set:** Norwegian airports with real schedules (recommended), or the current hubs and Dublin with actual-only OpenSky movements (no real delays, cannot commit samples).
2. **Movement-based schema** (nullable far-end times) versus keeping both-ends flights (would require synthesising times; not recommended).
3. **ClickHouse ingestion topics:** second `debezium-json` topics from Flink (recommended) versus reading `upsert-kafka` topics and accepting that deletes are lost (acceptable only if rows expire by TTL instead of being deleted).
4. **ClickHouse version:** 26.8 LTS (recommended) or 26.11 stable.
5. **History path:** Iceberg by path first (recommended), Polaris `DataLakeCatalog` second; drop the native Paimon engine.
6. **ClickHouse justification wording** in the README ("serving layer to demonstrate the pattern", recommended) and whether to add the optional ADS-B track panel (needs OpenSky, no committed samples).
7. **Memory budget:** accept 4.5 to 5 GB total for the stack, or reduce Flink or leave ClickHouse out of the default profile (a compose profile `serving` would keep the default stack small).
