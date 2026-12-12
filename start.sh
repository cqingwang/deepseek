#!/usr/bin/env bash
# Start the christop TP4 target on spark-a..d from the parent-managed env.
#
# argv comes from `bin/spark --cluster-config <profile> render <node>`, so the
# recipe/site profile stays the only source: this script adds no serving flags.
# Env contract (written by spark/deploy.sh -> program.py query-managed-env):
#   TARGET_CONTAINER_PREFIX, HEAD_MANAGEMENT_IP, WORKER_MANAGEMENT_IPS,
#   WORKER_RANKS, PORT, IMAGE, IMAGE_ID, DS41F_CONFIG_FILE
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env.christop}"
FIXED_ENV_FILE="${FIXED_ENV_FILE:-$ROOT/.env.christop.example}"
ACTION="${1:-serve}"
SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=8)
DRY_RUN=0
[ "${2:-}" = "--dry-run" ] && DRY_RUN=1

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "[+] $*"; }
warn() { echo "[!] $*" >&2; }

[ -f "$ENV_FILE" ] || die "missing managed env: $ENV_FILE"
[ -f "$FIXED_ENV_FILE" ] || die "missing fixed env template: $FIXED_ENV_FILE"
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

[ "$ACTION" = "serve" ] || die "unsupported action: $ACTION (only serve)"
for key in TARGET_CONTAINER_PREFIX HEAD_MANAGEMENT_IP WORKER_MANAGEMENT_IPS \
           WORKER_RANKS PORT IMAGE IMAGE_ID MODEL_DIR MODEL_CONTAINER_PATH API_KEY \
           MEM_MIN_REQUIRED_GIB \
           DS41F_CONFIG_FILE \
           DS41F_MAX_NUM_SEQS DS41F_MAX_MODEL_LEN DS41F_MAX_NEW_TOKENS \
           DS41F_THINKING_TOKEN_BUDGET DS41F_MAX_NUM_BATCHED_TOKENS \
           DS41F_NUM_SPECULATIVE_TOKENS DS41F_MAX_IMAGES_PER_REQUEST \
           DS41F_DEFAULT_ENABLE_THINKING DS41F_REASONING_EFFORT; do
  [ -n "${!key:-}" ] || die "missing managed parameter $key"
done

# The fixed template is the container allow-list: a managed env that lost one of
# its keys would silently drop an upstream setting.
missing="$(python3 - "$FIXED_ENV_FILE" "$ENV_FILE" <<'KEYS'
import sys
def keys(path):
    found = {}
    for raw in open(path, encoding="utf-8"):
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith(("source ", ". ")):
            continue
        key, sep, _ = line.partition("=")
        if sep and key.replace("_", "").isalnum():
            found[key] = True
    return found
fixed, merged = keys(sys.argv[1]), keys(sys.argv[2])
print(" ".join(sorted(set(fixed) - set(merged))))
KEYS
)"
[ -z "$missing" ] || die "managed env lost fixed keys: $missing"

CONFIG="${DS41F_CONFIG_FILE}"
case "$CONFIG" in /*) ;; *) CONFIG="$ROOT/$CONFIG" ;; esac
[ -f "$CONFIG" ] || die "missing cluster profile: $CONFIG"
PROFILE="${CONFIG#"$ROOT"/}"

read -r -a WORKER_IP_LIST <<< "$WORKER_MANAGEMENT_IPS"
read -r -a WORKER_RANK_LIST <<< "$WORKER_RANKS"
[ "${#WORKER_IP_LIST[@]}" -eq 3 ] || die "expected three worker IPs, got ${#WORKER_IP_LIST[@]}"
[ "${#WORKER_RANK_LIST[@]}" -eq 3 ] || die "expected three worker ranks, got ${#WORKER_RANK_LIST[@]}"

# The recipe renders the argv; the parent's business limits are mapped onto it by
# this target's own scripts/site_serve.py (no other target's launcher is read).
#
# The render runs under a clean environment: the managed env also holds the
# container's cache paths (/cache/...), which do not exist on the controller.
render() {
  env -i PATH="$PATH" HOME="$HOME" \
    python3 "$ROOT/bin/spark" --cluster-config "$PROFILE" render "$1" |
    env -i PATH="$PATH" HOME="$HOME" \
      API_KEY="${API_KEY:-}" \
      SPARK_DEPLOYMENT_PATH="$ROOT" \
      DS41F_MAX_NUM_SEQS="$DS41F_MAX_NUM_SEQS" \
      DS41F_MAX_MODEL_LEN="$DS41F_MAX_MODEL_LEN" \
      DS41F_MAX_NEW_TOKENS="$DS41F_MAX_NEW_TOKENS" \
      DS41F_THINKING_TOKEN_BUDGET="$DS41F_THINKING_TOKEN_BUDGET" \
      DS41F_MAX_NUM_BATCHED_TOKENS="$DS41F_MAX_NUM_BATCHED_TOKENS" \
      DS41F_NUM_SPECULATIVE_TOKENS="$DS41F_NUM_SPECULATIVE_TOKENS" \
      DS41F_MAX_IMAGES_PER_REQUEST="$DS41F_MAX_IMAGES_PER_REQUEST" \
      DS41F_DEFAULT_ENABLE_THINKING="$DS41F_DEFAULT_ENABLE_THINKING" \
      DS41F_REASONING_EFFORT="$DS41F_REASONING_EFFORT" \
      PORT="$PORT" \
      MODEL_DIR="$MODEL_DIR" \
      MODEL_CONTAINER_PATH="$MODEL_CONTAINER_PATH" \
      IMAGE="$IMAGE" \
      GLOO_SOCKET_IFNAME="${GLOO_SOCKET_IFNAME:-}" \
      TP_SOCKET_IFNAME="${TP_SOCKET_IFNAME:-}" \
      NCCL_SOCKET_IFNAME="${NCCL_SOCKET_IFNAME:-}" \
      NCCL_IB_SUBNET_PREFIX_LEN="${NCCL_IB_SUBNET_PREFIX_LEN:-}" \
      NCCL_IB_GID_INDEX="${NCCL_IB_GID_INDEX:-}" \
      python3 "$ROOT/scripts/site_serve.py"
}

node_name_for_rank() {
  python3 - "$ROOT" "$PROFILE" "$1" <<'NODEMAP'
import json, sys
root, profile_path, rank = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, root + "/scripts")
import recipe
profile = json.load(open(root + "/" + profile_path))
base = recipe.resolve(json.load(open(root + "/config/cluster.json")), "tp4-ring")
cluster = recipe.overlay(profile, base) if recipe.is_overlay(profile) else profile
nodes = json.load(open(root + "/" + cluster["nodes_config"]))
print(next(n["name"] for n in nodes["nodes"] if str(n["rank"]) == rank))
NODEMAP
}

run_on_node() {
  local node="$1" command="$2"
  if [ "$node" = "spark-a" ]; then
    bash -c "$command"
  else
    local index ip
    for index in 0 1 2; do
      if [ "$(node_name_for_rank "$((index + 1))")" = "$node" ]; then
        ip="${WORKER_IP_LIST[$index]}"
        ssh "${SSH_OPTS[@]}" "chan@$ip" "$command" </dev/null
        return
      fi
    done
    die "unknown node $node"
  fi
}

stop_memguard() {
  local node="$1" rank="$2"
  run_on_node "$node" "sudo -n systemctl stop $(printf '%q' "${TARGET_CONTAINER_PREFIX}-r${rank}-memguard.service") 2>/dev/null || true" \
    >/dev/null 2>&1 || true
}

assert_mem_min_required() {
  local node="$1" available command index ip
  command="awk '/^MemAvailable:/ { printf \"%d\", \$2 / 1048576 }' /proc/meminfo"
  if [ "$node" = "spark-a" ]; then
    available="$(bash -c "$command")"
  else
    available=""
    for index in 0 1 2; do
      if [ "$(node_name_for_rank "$((index + 1))")" = "$node" ]; then
        ip="${WORKER_IP_LIST[$index]}"
        available="$(ssh "${SSH_OPTS[@]}" "chan@$ip" "$command" </dev/null)"
        break
      fi
    done
  fi
  [ -n "$available" ] || die "$node: 无法读取 MemAvailable"
  [ "$available" -ge "$MEM_MIN_REQUIRED_GIB" ] \
    || die "$node: MemAvailable ${available} GiB 低于 MEM_MIN_REQUIRED_GIB=${MEM_MIN_REQUIRED_GIB} GiB；请释放资源后重试"
}

info "profile $PROFILE; image $IMAGE ($IMAGE_ID)"
if [ "$DRY_RUN" = 1 ]; then
  for rank in 0 1 2 3; do
    node="$(node_name_for_rank "$rank")"
    echo "== rank $rank ($node) =="
    render "$node"
    echo
  done
  exit 0
fi

info "stopping stale memguards"
for rank in 0 1 2 3; do
  stop_memguard "$(node_name_for_rank "$rank")" "$rank"
done

info "checking required available memory (${MEM_MIN_REQUIRED_GIB} GiB)"
for rank in 0 1 2 3; do
  assert_mem_min_required "$(node_name_for_rank "$rank")"
done

info "pre-arming startup memguards"
for rank in 0 1 2 3; do
  node="$(node_name_for_rank "$rank")"
  run_on_node "$node" "cd $ROOT && scripts/memguard-start.sh $(printf '%q' "${TARGET_CONTAINER_PREFIX}-r${rank}") startup 5 0.25 120 prelaunch" \
    >/dev/null || die "$node: cannot pre-arm startup memguard"
done

info "launching ranks 1..3"
for rank in 1 2 3; do
  node="$(node_name_for_rank "$rank")"
  command="$(render "$node")"
  run_on_node "$node" "$command" >/dev/null || die "$node: launch failed"
  info "$node: launched rank $rank"
done

info "launching rank 0"
run_on_node "spark-a" "$(render spark-a)" >/dev/null || die "spark-a: launch failed"

info "waiting for http://127.0.0.1:$PORT/v1/models"
for _ in $(seq 1 360); do
  if curl -fsS --max-time 3 \
    -H "Authorization: Bearer $API_KEY" \
    "http://127.0.0.1:$PORT/v1/models" >/dev/null 2>&1; then
    break
  fi
  sleep 10
done
curl -fsS --max-time 5 \
  -H "Authorization: Bearer $API_KEY" \
  "http://127.0.0.1:$PORT/v1/models" >/dev/null \
  || die "API did not become ready on port $PORT"

info "switching every node to steady memguard"
for rank in 0 1 2 3; do
  node="$(node_name_for_rank "$rank")"
  run_on_node "$node" "cd $ROOT && scripts/memguard-start.sh $(printf '%q' "${TARGET_CONTAINER_PREFIX}-r${rank}") steady 3 2 0 running" \
    >/dev/null || warn "$node: steady memguard returned non-zero"
done
info "christop ready on $PORT"
