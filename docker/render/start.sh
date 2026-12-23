#!/bin/sh
# Starts the single-container demo (see docker/Dockerfile.render). If any process exits, the container
# stops, so the host restarts it.
set -eu

DATA=${TRIB_DEMO_DATA_DIR:-/tmp/tributary}
HEAP=${TRIB_DEMO_HEAP_MB:-96}
mkdir -p "$DATA"

export TRIB_CONTROLLER_MODE=raft
export TRIB_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9091,2@127.0.0.1:9092,3@127.0.0.1:9093
export TRIB_HOST=127.0.0.1
export TRIB_ADVERTISED_HOST=127.0.0.1
export TRIB_LOG_LEVEL=${TRIB_LOG_LEVEL:-info}

PIDS=""
for id in 1 2 3; do
  TRIB_BROKER_ID=$id TRIB_PORT=909$id TRIB_METRICS_PORT=940$id TRIB_DATA_DIR="$DATA/broker-$id" \
    node --max-old-space-size="$HEAP" packages/broker/dist/bin/broker.js &
  PIDS="$PIDS $!"
done

TRIB_BOOTSTRAP=127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093 TRIB_ADMIN_HOST=127.0.0.1 TRIB_ADMIN_PORT=8080 \
  TRIB_ADMIN_USE_STORES=false node --max-old-space-size="$HEAP" packages/admin-api/dist/bin/admin-api.js &
PIDS="$PIDS $!"

if [ "${TRIB_DEMO_TRAFFIC:-true}" = "true" ]; then
  node --max-old-space-size=64 docker/render/demo-traffic.mjs &
  PIDS="$PIDS $!"
fi

sed "s/__PORT__/${PORT:-10000}/" /etc/nginx/tributary.conf.template > /etc/nginx/http.d/tributary.conf
nginx -g 'daemon off;' &
PIDS="$PIDS $!"

stop() {
  # shellcheck disable=SC2086
  kill $PIDS 2>/dev/null || true
  wait
}
trap 'stop; exit 0' TERM INT

# Stop everything as soon as one process exits.
while :; do
  for pid in $PIDS; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "process $pid exited; stopping the demo" >&2
      stop
      exit 1
    fi
  done
  sleep 2
done
