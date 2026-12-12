"""The fixed airport set. Keep in sync with docker/postgres/init.sql."""

STATIONS: dict[str, str] = {  # IATA -> ICAO
    "LHR": "EGLL",
    "AMS": "EHAM",
    "FRA": "EDDF",
    "CDG": "LFPG",
    "MAD": "LEMD",
    "ZRH": "LSZH",
    "CPH": "EKCH",
    "FCO": "LIRF",
}
ICAO_TO_IATA = {icao: iata for iata, icao in STATIONS.items()}
