#!/usr/bin/env bash
# VM-side: count scheduled (trigger) executions since ISO timestamp for current project.
# Usage: vm-sched-count.sh <compose-file.yml> <since_iso_utc>
set -eu
cd ~/lab/experiments/ART-024
CFG="$1"; SINCE="$2"
set -a; source .env; set +a
docker compose --env-file .env -f "compose/$CFG" exec -T postgres psql -U n8n -d n8n -t -A -F '|' -c "
SELECT mode, status, count(*),
  coalesce(round(avg(extract(epoch from (\"stoppedAt\"-\"startedAt\"))*1000))::int,0) AS avg_ms,
  coalesce(max(extract(epoch from (\"stoppedAt\"-\"startedAt\"))*1000)::int,0) AS max_ms
FROM execution_entity
WHERE mode='trigger' AND \"startedAt\" >= '$SINCE'::timestamptz
GROUP BY mode, status ORDER BY status;"
