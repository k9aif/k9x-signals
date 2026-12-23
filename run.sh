#!/usr/bin/env bash
# K9X Signals, local development: uvicorn with reload on port 8132 (settings from .env).
set -euo pipefail
cd "$(dirname "$0")"
exec uvicorn signals.api:app --host 127.0.0.1 --port "${SIGNALS_PORT:-8132}" --reload
