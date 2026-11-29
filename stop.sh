#!/usr/bin/env bash
# Stop every christop rank and its memguard on spark-a..d.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env.christop}"
SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=8)

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "[+] $*"; }

[ -f "$ENV_FILE" ] || die "missing managed env: $ENV_FILE"
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

for key in TARGET_CONTAINER_PREFIX HEAD_MANAGEMENT_IP WORKER_MANAGEMENT_IPS PORT; do
  [ -n "${!key:-}" ] || die "missing managed parameter $key"
done

TARGETS=("$HEAD_MANAGEMENT_IP")
for ip in $WORKER_MANAGEMENT_IPS; do TARGETS+=("$ip"); done

remote_stop() {
  local prefix="$1" port="$2"
  for rank in 0 1 2 3; do
    sudo -n systemctl stop "${prefix}-r${rank}-memguard.service" 2>/dev/null || true
    docker rm -f "${prefix}-r${rank}" >/dev/null 2>&1 || true
  done
  # Only the head answers the API; on workers this is a harmless no-op.
  if [ "$(hostname)" = "spark-a" ]; then
    for _ in $(seq 1 12); do
      code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:${port}/v1/models" || true)"
      [ "$code" = "000" ] && return 0
      sleep 2
    done
    echo "WARN: port ${port} still answers ${code}" >&2
  fi
}

info "stopping ${TARGET_CONTAINER_PREFIX}-r0..3"
for ip in "${TARGETS[@]}"; do
  if [ "$ip" = "$HEAD_MANAGEMENT_IP" ]; then
    remote_stop "$TARGET_CONTAINER_PREFIX" "$PORT"
  else
    ssh "${SSH_OPTS[@]}" "chan@$ip" "$(declare -f remote_stop); remote_stop $(printf '%q' "$TARGET_CONTAINER_PREFIX") $(printf '%q' "$PORT")" </dev/null
  fi
done

info "leftover:"
for ip in "${TARGETS[@]}"; do
  if [ "$ip" = "$HEAD_MANAGEMENT_IP" ]; then
    docker ps -a --format '{{.Names}}' | grep -E "^${TARGET_CONTAINER_PREFIX}-r[0-9]+$" || echo "  $ip none"
  else
    ssh "${SSH_OPTS[@]}" "chan@$ip" "docker ps -a --format '{{.Names}}' | grep -E '^${TARGET_CONTAINER_PREFIX}-r[0-9]+\$' || echo '  $ip none'" </dev/null
  fi
done
info "christop stopped"
