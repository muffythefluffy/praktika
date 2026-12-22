#!/usr/bin/env bash
set -uo pipefail

cd "$(dirname "$(readlink -f "$0")")"

WEB_HOST="${WEB_HOST:-127.0.0.1}"
WEB_PORT="${WEB_PORT:-8000}"

.venv/bin/uvicorn main:app --host "$WEB_HOST" --port "$WEB_PORT" &
WEB_PID=$!

.venv/bin/python bot.py &
BOT_PID=$!

cleanup() {
    trap - EXIT INT TERM
    kill "$WEB_PID" "$BOT_PID" 2>/dev/null || true
    wait "$WEB_PID" "$BOT_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "Веб: http://${WEB_HOST}:${WEB_PORT} (PID ${WEB_PID})"
echo "Бот: PID ${BOT_PID}"
echo "Остановка — Ctrl+C"

wait -n
STATUS=$?
exit "$STATUS"
