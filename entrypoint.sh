#!/bin/sh
set -eu

mkdir -p /app/data/logs

# Sync loop: wait for the API to answer, then run the NS poller every
# five minutes. Runs sequentially in the same container as the API and
# inherits its environment directly.
(
  while ! curl -fsS "http://127.0.0.1:${PORT:-3333}/api/health" >/dev/null 2>&1; do
    sleep 2
  done
  while true; do
    /opt/cron-venv/bin/python /app/cron/main.py || true
    sleep 300
  done
) >>/app/data/logs/cron.log 2>&1 &
CRON_LOOP_PID=$!

NODE_PID=""
trap 'kill $CRON_LOOP_PID $NODE_PID 2>/dev/null; exit 0' TERM INT

node app.js &
NODE_PID=$!
wait $NODE_PID
