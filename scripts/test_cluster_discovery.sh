#!/usr/bin/env bash
# scripts/test_cluster_discovery.sh
# E2E Multi-Process Dynamic Cluster Discovery Test for Linux / macOS

set -euo pipefail

KEEP_RUNNING=false
for arg in "$@"; do
  case "$arg" in
    -keep-running|--keep-running)
      KEEP_RUNNING=true
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      echo "Usage: $0 [--keep-running]" >&2
      exit 1
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ROOT_DIR}"

export CGO_ENABLED=0

TMP_RUN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/airmq_cluster_test.XXXXXX")"
BROKER_BIN="${TMP_RUN_DIR}/airmq"
PEBBLE_DIR1="${TMP_RUN_DIR}/pebble_node1"
PEBBLE_DIR2="${TMP_RUN_DIR}/pebble_node2"
PEBBLE_DIR3="${TMP_RUN_DIR}/pebble_node3"

P1_PID=""
P2_PID=""
P3_PID=""

cleanup() {
  if [ "${KEEP_RUNNING}" = false ]; then
    echo ""
    echo "Shutting down background Broker processes and cleaning temporary artifacts..."
    for pid in "${P1_PID}" "${P2_PID}" "${P3_PID}"; do
      if [ -n "${pid}" ] && kill -0 "${pid}" 2>/dev/null; then
        kill "${pid}" 2>/dev/null || true
      fi
    done
    wait 2>/dev/null || true
    rm -rf "${TMP_RUN_DIR}"
  else
    echo ""
    echo "[INFO] --keep-running specified. Broker processes are kept alive (PIDs: ${P1_PID}, ${P2_PID}, ${P3_PID})."
    echo "[INFO] Temp artifacts directory: ${TMP_RUN_DIR}"
  fi
}
trap cleanup EXIT INT TERM

pick_free_port() {
  local fallback="$1"
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
  else
    echo "${fallback}"
  fi
}

wait_for_port() {
  local port="$1"
  local label="$2"
  local attempts=0
  while [ "${attempts}" -lt 40 ]; do
    if command -v python3 >/dev/null 2>&1; then
      if python3 -c "import socket; s=socket.socket(); s.settimeout(0.2); s.connect(('127.0.0.1', ${port})); s.close()" 2>/dev/null; then
        return 0
      fi
    elif (echo >/dev/tcp/127.0.0.1/"${port}") 2>/dev/null; then
      return 0
    fi
    attempts=$((attempts + 1))
    sleep 0.25
  done
  echo "[ERROR] Timed out waiting for ${label} on 127.0.0.1:${port}" >&2
  return 1
}

MQTT_PORT1="$(pick_free_port 21883)"
MQTT_PORT2="$(pick_free_port 21884)"
MQTT_PORT3="$(pick_free_port 21885)"
RPC_PORT1="$(pick_free_port 29991)"
RPC_PORT2="$(pick_free_port 29992)"
RPC_PORT3="$(pick_free_port 29993)"

echo "================================================================================"
echo "   AirMQ Decentralized Dynamic Discovery Multi-Process Test (Linux / macOS)     "
echo "================================================================================"

echo ""
echo "[1/4] Building airmq binary (CGO_ENABLED=0)..."
go build -o "${BROKER_BIN}" ./cmd/broker
echo "[OK] airmq binary ready: ${BROKER_BIN}"

echo ""
echo "[2/4] Starting 3 independent Broker nodes locally..."
echo "  - Node-1: MQTT :${MQTT_PORT1} | Cluster RPC :${RPC_PORT1} (Seed Node)"
echo "  - Node-2: MQTT :${MQTT_PORT2} | Cluster RPC :${RPC_PORT2} (Seed -> Node-1)"
echo "  - Node-3: MQTT :${MQTT_PORT3} | Cluster RPC :${RPC_PORT3} (Seed -> Node-2 ONLY)"

"${BROKER_BIN}" \
  -addr="tcp://127.0.0.1:${MQTT_PORT1}" \
  -cluster-node=node-1 \
  -cluster-listen="127.0.0.1:${RPC_PORT1}" \
  -store=pebble \
  -pebble-dir="${PEBBLE_DIR1}" \
  > "${TMP_RUN_DIR}/node1.log" 2>&1 &
P1_PID=$!
wait_for_port "${MQTT_PORT1}" "Node-1 MQTT"
wait_for_port "${RPC_PORT1}" "Node-1 Cluster RPC"

"${BROKER_BIN}" \
  -addr="tcp://127.0.0.1:${MQTT_PORT2}" \
  -cluster-node=node-2 \
  -cluster-listen="127.0.0.1:${RPC_PORT2}" \
  -cluster-seeds="127.0.0.1:${RPC_PORT1}" \
  -store=pebble \
  -pebble-dir="${PEBBLE_DIR2}" \
  > "${TMP_RUN_DIR}/node2.log" 2>&1 &
P2_PID=$!
wait_for_port "${MQTT_PORT2}" "Node-2 MQTT"
wait_for_port "${RPC_PORT2}" "Node-2 Cluster RPC"

"${BROKER_BIN}" \
  -addr="tcp://127.0.0.1:${MQTT_PORT3}" \
  -cluster-node=node-3 \
  -cluster-listen="127.0.0.1:${RPC_PORT3}" \
  -cluster-seeds="127.0.0.1:${RPC_PORT2}" \
  -store=pebble \
  -pebble-dir="${PEBBLE_DIR3}" \
  > "${TMP_RUN_DIR}/node3.log" 2>&1 &
P3_PID=$!
wait_for_port "${MQTT_PORT3}" "Node-3 MQTT"
wait_for_port "${RPC_PORT3}" "Node-3 Cluster RPC"

echo ""
echo "[3/4] Waiting 2 seconds for PEX gossip topology convergence..."
sleep 2

for idx in 1 2 3; do
  pid_var="P${idx}_PID"
  if ! kill -0 "${!pid_var}" 2>/dev/null; then
    echo "[ERROR] Node-${idx} exited unexpectedly! Log:" >&2
    cat "${TMP_RUN_DIR}/node${idx}.log" >&2
    exit 1
  fi
done

echo ""
echo "[4/4] Executing E2E cluster discovery & pub/sub validation..."
CLUSTER_RES=0
SERVER_RES=0

go test -v -count=1 ./pkg/cluster -run "TestCluster_ThreeNode_DynamicDiscovery" || CLUSTER_RES=$?
go test -v -count=1 ./pkg/server -run "TestServer_Cluster_DynamicDiscovery_FullMesh_E2E" || SERVER_RES=$?

echo ""
echo "================================================================================"
if [ "${CLUSTER_RES}" -eq 0 ] && [ "${SERVER_RES}" -eq 0 ]; then
  echo "[SUCCESS] Decentralized Dynamic Discovery & Full-Mesh E2E PASS 100%!"
  exit 0
else
  echo "[FAILURE] Discovery tests failed, please check output above."
  exit 1
fi
