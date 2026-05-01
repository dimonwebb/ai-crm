#!/usr/bin/env bash
set -euo pipefail
uvicorn app.main:app --host ${APP_HOST:-0.0.0.0} --port ${APP_PORT:-8080} --workers ${UVICORN_WORKERS:-2}
