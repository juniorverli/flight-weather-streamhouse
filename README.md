# flight-weather-streamhouse

Work in progress: a run-on-a-laptop streamhouse for flights affected by weather.
Postgres changes are captured by Flink CDC into Kafka, Flink SQL joins them with METAR weather
and computes passenger connection risk, and the results land in Apache Paimon tables on
RustFS with Iceberg metadata, read by DuckDB and a small dashboard.

Inspired by Confluent's "River Air" flight-disruptions workshop
(https://github.com/confluentinc/quickstart-streamhouse/blob/master/docs/flight-disruptions/workshop.md).
No code or data is copied from it.

**This branch is paused before the table-format decision. See [STATUS.md](STATUS.md)** for what
works, what was run, versions, and what is missing. The full README is not written yet.

```
docker compose up --build        # WEATHER_MODE=replay for the offline storm scenario
open http://127.0.0.1:8000       # dashboard; Flink UI on :8081
uv run pytest                    # unit tests; the Flink SQL tests need docker or podman
```

MIT licensed.
