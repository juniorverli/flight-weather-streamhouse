#!/usr/bin/env bash
# Submit a Flink SQL pipeline to the session cluster, unless a job with the same
# name is already running (so `docker compose up` is safe to repeat).
#
# usage: run-sql.sh <pipeline-name> <file.sql> [<file.sql> ...]
#   The files are concatenated in the order given, ${VARS} are substituted from
#   the environment (only the seven listed below), and the result is run with
#   `sql-client.sh -f`.
set -euo pipefail

name="$1"; shift
rest="http://${JOB_MANAGER_RPC_ADDRESS:-flink-jobmanager}:8081"

echo "[run-sql] waiting for Flink at $rest"
until curl -fsS "$rest/overview" 2>/dev/null | grep -Eq '"taskmanagers":[1-9]'; do sleep 2; done

if curl -fsS "$rest/jobs/overview" | tr '}' '\n' | grep -F "\"name\":\"$name\"" | grep -q '"state":"RUNNING"'; then
  echo "[run-sql] job '$name' is already running, nothing to do"
  exit 0
fi

script="$(mktemp --suffix=.sql)"
cat "$@" | envsubst '${POSTGRES_USER} ${POSTGRES_PASSWORD} ${S3_ENDPOINT} ${S3_ACCESS_KEY} ${S3_SECRET_KEY} ${POLARIS_CLIENT_ID} ${POLARIS_CLIENT_SECRET}' > "$script"

echo "[run-sql] submitting '$name' from: $*"
"$FLINK_HOME/bin/sql-client.sh" embedded -f "$script" | tee "$script.log"

# sql-client exits 0 even when a statement failed, so check what actually happened.
if grep -Eq 'ParseException|SqlValidatorException|\[ERROR\]|Exception in thread|ValidationException' "$script.log"; then
  echo "[run-sql] a statement failed, see the output above" >&2
  exit 1
fi
for _ in $(seq 1 30); do
  if curl -fsS "$rest/jobs/overview" | tr '}' '\n' | grep -F "\"name\":\"$name\"" | grep -q '"state":"RUNNING"'; then
    echo "[run-sql] job '$name' is running"
    exit 0
  fi
  sleep 2
done
echo "[run-sql] job '$name' did not reach RUNNING" >&2
exit 1
