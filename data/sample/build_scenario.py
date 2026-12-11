"""Builds metar_scenario.jsonl: a SYNTHETIC weather scenario for demos, in the same shape as the
aviationweather.gov JSON API. It starts from the recorded calm observations (metar_recorded.json)
and overlays invented conditions. Every record carries "synthetic": true.

    python data/sample/build_scenario.py

Frames (one JSON array per line):
  0-1  calm, as recorded
  2    thunderstorm builds at Frankfurt, wind picks up at Amsterdam
  3    thunderstorm over Frankfurt, freezing fog at London Heathrow
  4    both persist, strong gusts at Amsterdam, low cloud at Zurich
  5    improving: Frankfurt and Amsterdam moderate, London fog lifting
  6    back to calm
"""

import copy
import json
from pathlib import Path

here = Path(__file__).parent
base = json.loads((here / "metar_recorded.json").read_text())
by_icao = {r["icaoId"]: r for r in base}


def station(icao, **changes):
    rec = copy.deepcopy(by_icao[icao])
    rec.update(changes)
    rec["synthetic"] = True
    rec["metarType"] = "SYNTHETIC"
    return rec


def raw(icao, wind, vis, wx, cloud, extra=""):
    return f"SYNTHETIC {icao} {wind} {vis} {wx} {cloud} {extra}".replace("  ", " ").strip()


def calm():
    return [station(icao) for icao in by_icao]


def with_overrides(overrides):
    frame = calm()
    for i, rec in enumerate(frame):
        if rec["icaoId"] in overrides:
            frame[i] = station(rec["icaoId"], **overrides[rec["icaoId"]])
    return frame


frames = [
    calm(),
    calm(),
    with_overrides({
        "EDDF": dict(wspd=18, wgst=30, wdir=250, visib=3.0, wxString="VCTS -SHRA",
                     clouds=[{"cover": "BKN", "base": 2500}],
                     rawOb=raw("EDDF", "25018G30KT", "5000", "VCTS -SHRA", "BKN025CB")),
        "EHAM": dict(wspd=26, wgst=34, wdir=270, wxString="",
                     rawOb=raw("EHAM", "27026G34KT", "9999", "", "FEW030")),
    }),
    with_overrides({
        "EDDF": dict(wspd=22, wgst=38, wdir=240, visib=1.0, wxString="+TSRA",
                     clouds=[{"cover": "OVC", "base": 900}],
                     rawOb=raw("EDDF", "24022G38KT", "1600", "+TSRA", "OVC009CB")),
        "EGLL": dict(wspd=3, wgst=None, wdir=100, visib=0.3, wxString="FZFG",
                     clouds=[{"cover": "OVX", "base": 100}],
                     rawOb=raw("EGLL", "10003KT", "0500", "FZFG", "VV001")),
        "EHAM": dict(wspd=28, wgst=36, wdir=270,
                     rawOb=raw("EHAM", "27028G36KT", "9999", "", "FEW030")),
    }),
    with_overrides({
        "EDDF": dict(wspd=20, wgst=34, wdir=240, visib=2.0, wxString="TSRA",
                     clouds=[{"cover": "BKN", "base": 1200}],
                     rawOb=raw("EDDF", "24020G34KT", "3200", "TSRA", "BKN012CB")),
        "EGLL": dict(wspd=3, wgst=None, wdir=100, visib=0.3, wxString="FZFG",
                     clouds=[{"cover": "OVX", "base": 100}],
                     rawOb=raw("EGLL", "10003KT", "0500", "FZFG", "VV001")),
        "EHAM": dict(wspd=30, wgst=44, wdir=280,
                     rawOb=raw("EHAM", "28030G44KT", "9999", "", "FEW030")),
        "LSZH": dict(wspd=8, wgst=None, wdir=280, visib=6.0,
                     clouds=[{"cover": "OVC", "base": 400}],
                     rawOb=raw("LSZH", "28008KT", "9999", "", "OVC004")),
    }),
    with_overrides({
        "EDDF": dict(wspd=14, wgst=24, wdir=260, visib=4.0, wxString="-RA",
                     clouds=[{"cover": "BKN", "base": 2000}],
                     rawOb=raw("EDDF", "26014G24KT", "6000", "-RA", "BKN020")),
        "EGLL": dict(wspd=4, wgst=None, wdir=120, visib=0.6, wxString="BR",
                     clouds=[{"cover": "BKN", "base": 300}],
                     rawOb=raw("EGLL", "12004KT", "1000", "BR", "BKN003")),
        "EHAM": dict(wspd=26, wgst=32, wdir=280,
                     rawOb=raw("EHAM", "28026G32KT", "9999", "", "FEW030")),
    }),
    calm(),
]
out = here / "metar_scenario.jsonl"
out.write_text("\n".join(json.dumps(f, separators=(",", ":")) for f in frames) + "\n")
print(f"wrote {out} with {len(frames)} frames")
