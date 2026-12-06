#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_ROOT"

if ! docker info >/dev/null 2>&1; then
  echo "Error: Docker daemon tidak aktif. Nyalakan Docker Desktop / Docker Engine dulu." >&2
  exit 1
fi

if [ ! -f .env ]; then
  cp src/.env.example .env
  echo "[info] Membuat .env dari src/.env.example"
fi

get_env_val() {
  local key="$1"
  local default_val="$2"
  local val="${!key:-}"
  if [ -z "$val" ] && [ -f .env ]; then
    val="$(grep -E "^${key}=" .env | tail -n 1 | cut -d'=' -f2- | tr -d '\r' || true)"
  fi
  echo "${val:-$default_val}"
}

PROJECT_NAME="${COMPOSE_PROJECT_NAME:-$(basename "$REPO_ROOT" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]//g')}"
DASHBOARD_PORT="$(get_env_val DASHBOARD_PORT 5000)"
AIRFLOW_PORT="$(get_env_val AIRFLOW_PORT 8080)"
POSTGRES_HOST_PORT="$(get_env_val POSTGRES_HOST_PORT 5432)"
MQTT_HOST_PORT="$(get_env_val MQTT_HOST_PORT 1883)"
KAFKA_HOST_PORT="$(get_env_val KAFKA_HOST_PORT 9092)"

CONFLICTS=()
while IFS=$'\t' read -r cname cports; do
  [ -z "$cname" ] && continue
  case "$cname" in
    "${PROJECT_NAME}-"*) continue ;;
  esac
  for port in "$DASHBOARD_PORT" "$AIRFLOW_PORT" "$POSTGRES_HOST_PORT" "$MQTT_HOST_PORT" "$KAFKA_HOST_PORT"; do
    if printf '%s' "$cports" | grep -qE "(:|->)${port}->"; then
      CONFLICTS+=("Port ${port} sedang dipakai container '${cname}'")
    fi
  done
done < <(docker ps --format "{{.Names}}\t{{.Ports}}")

if [ "${#CONFLICTS[@]}" -gt 0 ]; then
  echo "Ditemukan bentrok port dengan container Docker lain:" >&2
  for msg in "${CONFLICTS[@]}"; do
    echo "  - $msg" >&2
  done
  echo "Hentikan container tersebut dengan 'docker stop <nama>' atau ubah port di .env." >&2
  exit 1
fi

echo "[info] Menjalankan PID-C-05 dengan Docker Compose..."
if ! docker compose up --build -d --remove-orphans; then
  echo "" >&2
  echo "[warn] Build gagal. Jika error menyebut 'parent snapshot ... not found', jalankan:" >&2
  echo "       docker builder prune -af && ./src/scripts/start.sh" >&2
  exit 1
fi

echo ""
echo "PID-C-05 berjalan!"
echo "  - Dashboard Live & Historis : http://127.0.0.1:${DASHBOARD_PORT}"
echo "  - Airflow UI                : http://127.0.0.1:${AIRFLOW_PORT} (default: admin / admin)"
echo ""
echo "Catatan:"
echo "  - Tunggu ~1 menit sampai Airflow berstatus healthy (cek: docker compose ps)."
echo "  - Pada run pertama, backfill 7 hari & ETL warehouse berjalan otomatis di Airflow (~4-5 menit)."
echo "  - Untuk menghentikan: docker compose down"
