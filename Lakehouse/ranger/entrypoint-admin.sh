#!/bin/bash
set -euo pipefail

RANGER_HOME="${RANGER_HOME:-/opt/ranger}"
ADMIN_DIR="${RANGER_HOME}/admin"
DATA_DIR="${RANGER_HOME}/data"
MARKER="${DATA_DIR}/.setupDone"

mkdir -p "${DATA_DIR}" /var/log/ranger /var/run/ranger

if [ ! -e "${MARKER}" ]; then
  echo "[ranger-admin] Running first-time setup.sh..."
  cd "${ADMIN_DIR}"
  if ./setup.sh; then
    touch "${MARKER}"
    echo "[ranger-admin] setup.sh completed."
  else
    echo "[ranger-admin] ERROR: setup.sh failed" >&2
    exit 1
  fi
else
  echo "[ranger-admin] Existing setup marker found at ${MARKER}; skipping setup.sh"
fi

# Ensure install.properties-configured DB settings are applied on start
cd "${ADMIN_DIR}"
./ews/ranger-admin-services.sh start

# Initialize BOC Ranger service and policies once Admin API is ready
RANGER_URL="http://127.0.0.1:6080" \
RANGER_USER="${RANGER_ADMIN_USER:-admin}" \
RANGER_PASSWORD="${RANGER_ADMIN_PASSWORD:-RangerAdmin2026!}" \
python3 /opt/ranger/init_policies.py || echo "[ranger-admin] WARNING: init_policies.py exited non-zero" >&2

RANGER_ADMIN_PID=$(ps -ef | grep -v grep | grep -i "org.apache.ranger.server.tomcat.EmbeddedServer" | awk '{print $2}' | head -n 1 || true)
if [ -z "${RANGER_ADMIN_PID}" ]; then
  echo "[ranger-admin] ERROR: Ranger Admin process exited!" >&2
  exit 1
fi

echo "[ranger-admin] Running cleanly with PID ${RANGER_ADMIN_PID}"
exec tail --pid="${RANGER_ADMIN_PID}" -f /dev/null
