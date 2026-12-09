#!/bin/sh
set -eu
# System cron does not pass the container environment to jobs, and
# variable assignments in a cron.d file only apply to jobs in that same
# file. Prepend the container's variables to the sync job's own file
# (generated from the image's your_cron_job) so the job inherits them.
tmp=$(mktemp)
{
  printf 'API_KEY=%s\n' "${API_KEY:-}"
  printf 'MAKI_BASE_URL=%s\n' "${MAKI_BASE_URL:-}"
  printf 'WEBHOOK=%s\n' "${WEBHOOK:-}"
  printf 'LOG_FILE=%s\n' "${LOG_FILE:-}"
  cat /etc/cron.d/your_cron_job
} > "$tmp"
mv "$tmp" /etc/cron.d/maki-sync
rm -f /etc/cron.d/your_cron_job
chmod 644 /etc/cron.d/maki-sync
exec cron -f
