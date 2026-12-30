#!/usr/bin/env bash
# Runs in a subshell with synthetic credentials and a loopback S3 emulator.
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="$PWD" AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" SPARK_LOCAL_IP=127.0.0.1
AIRFLOW_HOME="$(mktemp -d)"
export AIRFLOW_HOME
export AWS_ACCESS_KEY_ID=testing AWS_SECRET_ACCESS_KEY=testing AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL_S3=http://127.0.0.1:5117 DOCK_BUCKET=dockpulse-local
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
unset AWS_PROFILE AWS_SESSION_TOKEN AWS_IGNORE_CONFIGURED_ENDPOINT_URLS
moto_server -H 127.0.0.1 -p 5117 >"$AIRFLOW_HOME/moto.log" 2>&1 &
pid=$!
sleep 2
kill -0 "$pid" || { cat "$AIRFLOW_HOME/moto.log"; exit 1; }
trap 'kill "$pid" 2>/dev/null || true; rm -rf "$AIRFLOW_HOME"' EXIT
python - <<'PY'
import boto3
s3=boto3.client("s3")
assert s3.meta.endpoint_url=="http://127.0.0.1:5117"
s3.create_bucket(Bucket="dockpulse-local")
PY
kill -0 "$pid"
airflow db migrate
python dockpulse.py seed 2026-03-01
airflow dags test dockpulse_daily 2026-03-01
python dockpulse.py verify 2026-03-01
