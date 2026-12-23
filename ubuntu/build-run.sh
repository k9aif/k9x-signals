#!/usr/bin/env bash
# K9X Signals: build and run helper (single container).
#   build | start | stop | logs | all
#
# build  bakes the commit and build time into the image (/api/health) and passes the latest k9-aif
#        on PyPI, so a rebuild installs a new framework release without --no-cache.
# start  runs on the host network, so KAFKA_BROKER and SIGNALS_DB_URL in .env name the broker and the
#        database as the host sees them. Port 8017; signals.k9x.ai reaches it through the Cloudflare tunnel.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
IMAGE="k9x-signals:latest"; CONTAINER="k9x-signals"; PORT=8017
RUNTIME_HOST_DIR="${HOME}/containers/volumes/k9x-signals/runtime"
ENV_FILE="$PROJECT_DIR/.env"

latest_k9aif() {
  curl -fsS --max-time 10 https://pypi.org/pypi/k9-aif/json 2>/dev/null \
    | python3 -c 'import sys, json; print(json.load(sys.stdin)["info"]["version"])' 2>/dev/null \
    || date -u +%Y%m%d        # PyPI unreachable: bust the pip layer once a day
}

case "${1:-help}" in
  build)
    cd "$PROJECT_DIR"
    COMMIT="$(git -c safe.directory="$PROJECT_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
    LATEST="$(latest_k9aif)"
    echo "Building $IMAGE at $COMMIT (k9-aif latest: $LATEST)"
    sudo podman build -t "$IMAGE" -f ubuntu/Containerfile \
      --build-arg SIGNALS_COMMIT="$COMMIT" \
      --build-arg SIGNALS_BUILT="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
      --build-arg K9AIF_LATEST="$LATEST" . ;;
  start)
    [[ -f "$ENV_FILE" ]] || { echo "Error: $ENV_FILE not found. Copy .env.example to .env."; exit 1; }
    [ -d "$RUNTIME_HOST_DIR" ] || sudo mkdir -p "$RUNTIME_HOST_DIR"
    [ -z "$(find "$RUNTIME_HOST_DIR" ! -uid 1001 -print -quit 2>/dev/null)" ] || sudo chown -R 1001:0 "$RUNTIME_HOST_DIR"
    sudo podman rm -f "$CONTAINER" >/dev/null 2>&1 || true
    sudo podman run -d --name "$CONTAINER" --restart=always --network host \
      --env-file "$ENV_FILE" -v "$RUNTIME_HOST_DIR:/app/runtime:Z" "$IMAGE"
    echo "K9X Signals on port $PORT" ;;
  stop) sudo podman stop "$CONTAINER" ;;
  logs) sudo podman logs -f "$CONTAINER" ;;
  all) "$0" build && "$0" start ;;
  *) echo "usage: $0 build|start|stop|logs|all" ;;
esac
