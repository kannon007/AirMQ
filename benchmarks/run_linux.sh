#!/usr/bin/env bash
set -euo pipefail

IDLE_CONNS="${IDLE_CONNS:-5000}"
BROKER_PROCS="${BROKER_PROCS:-0}"

echo "=== Linux epoll Head-to-Head Benchmark: AirMQ vs Mochi-MQTT v2 vs Mosquitto ==="
ulimit -n 65535 || true

# Start Mosquitto on port 18832 with anonymous access enabled
cat <<'EOF' > /tmp/mosquitto_bench.conf
listener 18832 127.0.0.1
allow_anonymous true
max_queued_messages 100000
EOF

mosquitto -c /tmp/mosquitto_bench.conf &
MOSQ_PID=$!
trap 'kill "${MOSQ_PID}" 2>/dev/null || true' EXIT
sleep 1

/usr/local/bin/compare \
  -airmq-bin=/usr/local/bin/airmq_bench_srv \
  -mochi-bin=/usr/local/bin/mochi_bench_srv \
  -external-name="Mosquitto 2.x" \
  -external-addr="127.0.0.1:18832" \
  -external-pid="${MOSQ_PID}" \
  -idle-conns="${IDLE_CONNS}" \
  -broker-procs="${BROKER_PROCS}"
