#!/bin/sh
# One-shot Polaris setup for the `polaris` compose profile. UNVERIFIED: written from the Polaris
# 1.9.1 management API spec and from juniorverli/paimon-iceberg-bench, not yet run in this project.
#
# Creates two catalogs on the RustFS bucket `warehouse`:
#   fws_paimon   base location s3://warehouse/paimon/iceberg  (sink paimon-polaris)
#   fws_iceberg  base location s3://warehouse/iceberg         (sink iceberg-polaris)
# and a read-only principal `fws_reader` (read grants only). Its generated credentials are
# written to /creds/reader.json for the dashboard. The Flink writer uses the bootstrap principal
# `root` (POLARIS_CLIENT_ID / POLARIS_CLIENT_SECRET), which is a local-only simplification.
#
# Runs in the Polaris image (sh and curl only). JSON is built by hand and parsed with sed.
set -eu

URL="${POLARIS_URL:-http://polaris:8181}"
REALM="${POLARIS_REALM:-POLARIS}"
BUCKET_URL="s3://warehouse"
S3_INTERNAL="${S3_INTERNAL_ENDPOINT:-http://rustfs:9000}"
CREDS_FILE="${POLARIS_CREDS_FILE:-/creds/reader.json}"

echo "[polaris-init] waiting for Polaris at $URL"
until curl -fsS "http://${POLARIS_HEALTH_HOST:-polaris}:8182/q/health" >/dev/null 2>&1; do sleep 2; done

TOKEN="$(curl -fsS -X POST "$URL/api/catalog/v1/oauth/tokens" \
  -H "Polaris-Realm: $REALM" -u "$POLARIS_CLIENT_ID:$POLARIS_CLIENT_SECRET" \
  -d grant_type=client_credentials -d scope=PRINCIPAL_ROLE:ALL \
  | sed -n 's/.*"access_token" *: *"\([^"]*\)".*/\1/p')"
[ -n "$TOKEN" ] || { echo "[polaris-init] could not get a token" >&2; exit 1; }

# api METHOD PATH [JSON]  -> prints the body, exits non-zero unless the status is 2xx or 409
api() {
  method="$1"; path="$2"; body="${3:-}"
  out="$(mktemp)"
  if [ -n "$body" ]; then
    code="$(curl -sS -o "$out" -w '%{http_code}' -X "$method" "$URL/api/management/v1$path" \
      -H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: $REALM" -H 'Content-Type: application/json' -d "$body")"
  else
    code="$(curl -sS -o "$out" -w '%{http_code}' -X "$method" "$URL/api/management/v1$path" \
      -H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: $REALM" -H 'Content-Type: application/json')"
  fi
  echo "[polaris-init] $method $path -> HTTP $code" >&2
  cat "$out"
  rm -f "$out"
  case "$code" in 2??|409) return 0 ;; *) return 1 ;; esac
}

create_catalog() { # name base-location
  api POST /catalogs "{\"catalog\":{\"name\":\"$1\",\"type\":\"INTERNAL\",\"readOnly\":false,
    \"properties\":{\"default-base-location\":\"$2\"},
    \"storageConfigInfo\":{\"storageType\":\"S3\",\"allowedLocations\":[\"$BUCKET_URL/\"],
      \"endpointInternal\":\"$S3_INTERNAL\",\"pathStyleAccess\":true,\"region\":\"us-east-1\",\"stsUnavailable\":true}}}" >/dev/null
}

grant() { # catalog catalog-role privilege
  api PUT "/catalogs/$1/catalog-roles/$2/grants" "{\"grant\":{\"type\":\"catalog\",\"privilege\":\"$3\"}}" >/dev/null
}

create_catalog fws_paimon  "$BUCKET_URL/paimon/iceberg"
create_catalog fws_iceberg "$BUCKET_URL/iceberg"

# Writer: root already holds service_admin, which is mapped to catalog_admin of every catalog.
for c in fws_paimon fws_iceberg; do grant "$c" catalog_admin CATALOG_MANAGE_CONTENT; done

# Reader: read-only grants on both catalogs, one principal role, one principal.
api POST /principal-roles '{"principalRole":{"name":"fws_reader_role"}}' >/dev/null
for c in fws_paimon fws_iceberg; do
  api POST "/catalogs/$c/catalog-roles" '{"catalogRole":{"name":"fws_reader"}}' >/dev/null
  for p in CATALOG_READ_PROPERTIES NAMESPACE_LIST NAMESPACE_READ_PROPERTIES TABLE_LIST TABLE_READ_PROPERTIES TABLE_READ_DATA; do
    grant "$c" fws_reader "$p"
  done
  api PUT "/principal-roles/fws_reader_role/catalog-roles/$c" '{"catalogRole":{"name":"fws_reader"}}' >/dev/null
done

# Create the principal; if it exists, reset its credentials (the old ones are not recoverable).
resp="$(mktemp)"
code="$(curl -sS -o "$resp" -w '%{http_code}' -X POST "$URL/api/management/v1/principals" \
  -H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: $REALM" -H 'Content-Type: application/json' \
  -d '{"principal":{"name":"fws_reader"},"credentialRotationRequired":false}')"
if [ "$code" = 409 ]; then
  code="$(curl -sS -o "$resp" -w '%{http_code}' -X POST "$URL/api/management/v1/principals/fws_reader/reset" \
    -H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: $REALM" -H 'Content-Type: application/json')"
fi
case "$code" in 2??) ;; *) echo "[polaris-init] principal fws_reader: HTTP $code" >&2; cat "$resp" >&2; exit 1 ;; esac
cid="$(sed -n 's/.*"clientId" *: *"\([^"]*\)".*/\1/p' "$resp" | head -n1)"
csec="$(sed -n 's/.*"clientSecret" *: *"\([^"]*\)".*/\1/p' "$resp" | head -n1)"
[ -n "$cid" ] && [ -n "$csec" ] || { echo "[polaris-init] no credentials in the response" >&2; exit 1; }
api PUT /principals/fws_reader/principal-roles '{"principalRole":{"name":"fws_reader_role"}}' >/dev/null

mkdir -p "$(dirname "$CREDS_FILE")"
printf '{"clientId":"%s","clientSecret":"%s"}\n' "$cid" "$csec" > "$CREDS_FILE"
chmod 644 "$CREDS_FILE"
echo "[polaris-init] done; reader credentials written to $CREDS_FILE"
