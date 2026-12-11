# Sample weather data

| File | What it is |
|------|------------|
| `metar_recorded.json` | A real response from `https://aviationweather.gov/api/data/metar?ids=EGLL,EHAM,EDDF,LFPG,LEMD,LSZH,EKCH,LIRF&format=json`, recorded on 2026-12-11 around 15:50 UTC. All eight stations were calm. NOAA/NWS data, public domain. |
| `metar_scenario.jsonl` | **Synthetic.** Seven frames in the same shape as the API, built from the recording by `build_scenario.py`, with a thunderstorm at Frankfurt, freezing fog at Heathrow and strong gusts at Amsterdam. Every record has `"synthetic": true` and `"metarType": "SYNTHETIC"`. |
| `build_scenario.py` | Regenerates `metar_scenario.jsonl`. |

Use them with the poller's replay mode, which never touches the network:

```
streamhouse-weather --mode replay --file data/sample/metar_scenario.jsonl --interval 10
```
