"""FastAPI app: a handful of read-only JSON endpoints and one static page."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse

from . import lake as lake_module
from .lake import Lake, S3Config, TableNotReady

STATIC = Path(__file__).parent / "static"
DEFAULT_WAREHOUSE = "s3://warehouse/paimon/streamhouse.db"


def _jsonable(value):
    return value.isoformat() if isinstance(value, datetime) else value


def create_app(lake: Lake | None = None) -> FastAPI:
    app = FastAPI(title="Flight weather streamhouse dashboard", docs_url=None, redoc_url=None)
    state: dict[str, Lake | None] = {"lake": lake}

    def get_lake() -> Lake:
        if state["lake"] is None:
            state["lake"] = Lake.open(
                os.environ.get("WAREHOUSE", DEFAULT_WAREHOUSE), S3Config.from_env()
            )
        return state["lake"]

    def serve(template: str, **params: int):
        try:
            rows = get_lake().rows(template, **params)
        except TableNotReady as exc:
            return JSONResponse({"ready": False, "reason": str(exc), "rows": []})
        return {"ready": True, "rows": [{k: _jsonable(v) for k, v in r.items()} for r in rows]}

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.get("/api/summary")
    def summary():
        result = serve(lake_module.SUMMARY)
        if isinstance(result, JSONResponse):
            return result
        return {"ready": True, **(result["rows"][0] if result["rows"] else {})}

    @app.get("/api/flights-at-risk")
    def flights_at_risk(limit: int = Query(25, ge=1, le=200)):
        return serve(lake_module.FLIGHTS_AT_RISK, limit=limit)

    @app.get("/api/passengers-to-rebook")
    def passengers_to_rebook(limit: int = Query(50, ge=1, le=500)):
        return serve(lake_module.PASSENGERS_TO_REBOOK, limit=limit)

    @app.get("/api/weather")
    def weather():
        return serve(lake_module.WEATHER)

    @app.get("/")
    def index():
        return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-store"})

    return app


def main() -> None:
    uvicorn.run(
        "fws_dashboard.app:create_app",
        factory=True,
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
    )


if __name__ == "__main__":
    main()
