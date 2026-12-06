#!/usr/bin/env bash
set -euo pipefail

airflow db migrate
airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname PID \
  --lastname C05 \
  --role Admin \
  --email admin@example.com >/dev/null 2>&1 || true

airflow scheduler &
SCHEDULER_PID=$!

(
  sleep 10
  if [ "${AIRFLOW_AUTO_TRIGGER:-true}" = "true" ]; then
    for _ in $(seq 1 30); do
      if airflow dags list-runs -d pid_c05_bus_warehouse_etl 2>/dev/null | grep -q "pid_c05_bus_warehouse_etl"; then
        break
      fi
      if airflow dags trigger pid_c05_bus_warehouse_etl >/dev/null 2>&1; then
        break
      fi
      sleep 2
    done
  fi
) &

cleanup() {
  kill "${SCHEDULER_PID}" >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

exec airflow webserver --port 8080
