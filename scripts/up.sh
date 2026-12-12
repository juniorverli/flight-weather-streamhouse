#!/usr/bin/env bash
# Start the stack with one lakehouse sink.
#
#   scripts/up.sh                         # paimon-table-location (default, verified)
#   scripts/up.sh paimon-polaris          # unverified: needs the Polaris profile
#   scripts/up.sh iceberg-polaris         # unverified
#   scripts/up.sh [<sink>] --readonly     # dashboard reads with a read-only RustFS user (unverified)
#
# Extra arguments go to `docker compose up` (for example `-d`). WEATHER_MODE=replay works as usual.
set -euo pipefail
cd "$(dirname "$0")/.."

sink="paimon-table-location"
readonly=0
args=()
for a in "$@"; do
  case "$a" in
    paimon-table-location|paimon-polaris|iceberg-polaris) sink="$a" ;;
    --readonly) readonly=1 ;;
    *) args+=("$a") ;;
  esac
done

profiles=()
[[ "$sink" == *-polaris ]] && profiles+=(polaris)
if [[ $readonly == 1 ]]; then
  profiles+=(readonly)
  export DASHBOARD_S3_ACCESS_KEY="${FWS_READER_ACCESS_KEY:-fws-reader}"
  export DASHBOARD_S3_SECRET_KEY="${FWS_READER_SECRET_KEY:-fws-reader-secret-0001}"
fi

export FWS_SINK="$sink"
COMPOSE_PROFILES="$(IFS=,; echo "${profiles[*]:-}")"
export COMPOSE_PROFILES
echo "[up] sink=$sink profiles=${COMPOSE_PROFILES:-none} readonly=$readonly" >&2
exec docker compose up --build ${args[@]+"${args[@]}"}
