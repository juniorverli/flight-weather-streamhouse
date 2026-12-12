# Sample weather data

| File | What it is |
|------|------------|
| `metar_recorded.json` | A real response from `https://aviationweather.gov/api/data/metar?ids=EGLL,EHAM,EDDF,LFPG,LEMD,LSZH,EKCH,LIRF&format=json`, recorded on 2026-12-11 around 15:50 UTC. All eight stations were calm. NOAA/NWS data, public domain. |
| `metar_scenario.jsonl` | **Synthetic.** Seven frames in the same shape as the API, built from the recording by `build_scenario.py`, with a thunderstorm at Frankfurt, freezing fog at Heathrow and strong gusts at Amsterdam. Every record has `"synthetic": true` and `"metarType": "SYNTHETIC"`. |
| `taf_recorded.json` | A real response from `https://aviationweather.gov/api/data/taf?ids=EGLL,EHAM,EDDF,LFPG,LEMD,LSZH,EKCH,LIRF&format=json` (TAF forecasts), recorded on 2026-12-12 around 09:30 UTC. NOAA/NWS data, public domain. |
| `taf_scenario.json` | **Synthetic.** The recorded TAFs with invented groups for Frankfurt (thunderstorm from +2 h), Heathrow (freezing fog from +3 h) and Amsterdam (a TEMPO gust group). In replay mode the poller shifts the times so each forecast reads as just issued. |
| `build_scenario.py` | Regenerates `metar_scenario.jsonl` and `taf_scenario.json`. |

Use them with the poller's replay mode, which never touches the network:

```
fws-weather --mode replay --file data/sample/metar_scenario.jsonl --interval 10
```
