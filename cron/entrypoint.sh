#!/bin/sh
set -eu
# System cron does not pass the container environment to jobs, so the
# sync's variables must be assigned inside the crontab that runs it.
# Install assignments + job as root's user crontab (replacing the one
# baked into the image from /etc/cron.d/your_cron_job, which has no
# assignments -- and /etc/cron.d entries would also need a user field).
tmp=$(mktemp)
{
  printf 'API_KEY=%s\n' "${API_KEY:-}"
  printf 'MAKI_BASE_URL=%s\n' "${MAKI_BASE_URL:-}"
  printf 'WEBHOOK=%s\n' "${WEBHOOK:-}"
  printf 'LOG_FILE=%s\n' "${LOG_FILE:-}"
  cat /etc/cron.d/your_cron_job
} > "$tmp"
crontab "$tmp"
rm -f "$tmp" /etc/cron.d/your_cron_job
exec cron -f
