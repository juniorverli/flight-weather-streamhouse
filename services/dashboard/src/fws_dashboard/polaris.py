"""Minimal Apache Polaris (Iceberg REST catalog) client: find the current metadata file of a table.

DuckDB then reads the table with `iceberg_scan('<metadata-location>')`, as juniorverli/
paimon-iceberg-bench did when it verified DuckDB 1.5.6 against Paimon's Iceberg metadata in
Polaris. Used only by the two Polaris sinks. UNVERIFIED in this project until the end-to-end run.

Read-only by construction: the only requests are the OAuth token call and GET table.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from pathlib import Path

import httpx


class PolarisError(Exception):
    """The catalog could not answer: unreachable, unknown table, or credentials rejected."""


@dataclass(frozen=True)
class PolarisConfig:
    url: str = "http://polaris:8181/api/catalog"
    catalog: str = "fws_paimon"
    namespace: str = "streamhouse"
    realm: str = "POLARIS"
    client_id: str | None = None
    client_secret: str | None = None
    credentials_file: Path | None = None

    @classmethod
    def from_env(cls, catalog: str) -> PolarisConfig:
        file = os.environ.get("FWS_POLARIS_CREDENTIALS_FILE")
        return cls(
            url=os.environ.get("FWS_POLARIS_URL", cls.url),
            catalog=catalog,
            realm=os.environ.get("FWS_POLARIS_REALM", cls.realm),
            client_id=os.environ.get("FWS_POLARIS_CLIENT_ID"),
            client_secret=os.environ.get("FWS_POLARIS_CLIENT_SECRET"),
            credentials_file=Path(file) if file else None,
        )

    def credentials(self) -> tuple[str, str]:
        """Explicit settings win; otherwise the file written by docker/polaris/bootstrap.sh."""
        if self.client_id and self.client_secret:
            return self.client_id, self.client_secret
        if self.credentials_file and self.credentials_file.exists():
            try:
                data = json.loads(self.credentials_file.read_text())
                return data["clientId"], data["clientSecret"]
            except (OSError, ValueError, KeyError) as exc:
                raise PolarisError(f"unreadable credentials file {self.credentials_file}") from exc
        raise PolarisError("no Polaris credentials (FWS_POLARIS_CLIENT_ID/SECRET or credentials file)")


class PolarisCatalog:
    def __init__(
        self, config: PolarisConfig, client: httpx.Client | None = None, clock=time.monotonic
    ):
        self.config = config
        self._client = client or httpx.Client(timeout=10)
        self._clock = clock
        self._token: tuple[str, float] | None = None  # (token, expires at)

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._get_token()}", "Polaris-Realm": self.config.realm}

    def _get_token(self) -> str:
        if self._token and self._clock() < self._token[1]:
            return self._token[0]
        client_id, client_secret = self.config.credentials()
        try:
            response = self._client.post(
                f"{self.config.url}/v1/oauth/tokens",
                auth=(client_id, client_secret),
                headers={"Polaris-Realm": self.config.realm},
                data={"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"},
            )
        except httpx.HTTPError as exc:
            raise PolarisError(f"Polaris unreachable: {exc}") from exc
        if response.status_code != 200:
            raise PolarisError(f"token request failed: HTTP {response.status_code}")
        body = response.json()
        lifetime = float(body.get("expires_in", 300))
        self._token = (body["access_token"], self._clock() + max(lifetime - 30, 1))
        return self._token[0]

    def metadata_location(self, table: str) -> str:
        c = self.config
        url = f"{c.url}/v1/{c.catalog}/namespaces/{c.namespace}/tables/{table}"
        try:
            response = self._client.get(url, headers=self._headers())
        except httpx.HTTPError as exc:
            raise PolarisError(f"Polaris unreachable: {exc}") from exc
        if response.status_code == 404:
            raise PolarisError(f"table {c.namespace}.{table} is not in catalog {c.catalog} yet")
        if response.status_code != 200:
            raise PolarisError(f"loading {table}: HTTP {response.status_code}")
        try:
            return response.json()["metadata-location"]
        except (ValueError, KeyError) as exc:
            raise PolarisError(f"loading {table}: no metadata-location in the response") from exc
