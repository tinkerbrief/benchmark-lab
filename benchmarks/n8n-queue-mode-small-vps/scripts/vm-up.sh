#!/usr/bin/env bash
# VM-side: switch to a config. Usage: vm-up.sh <compose-file.yml>
set -eu
cd ~/lab/experiments/ART-024
CFG="$1"
for p in regular-uncapped regular-capped queue-1w queue-2w; do
  docker compose -p "art024-$p" --env-file .env -f "compose/$p.yml" down --timeout 35 >/dev/null 2>&1 || true
done
docker compose --env-file .env -f "compose/$CFG" up -d
docker compose --env-file .env -f "compose/$CFG" ps --format '{{.Name}} {{.Status}}'
echo "UP $CFG"
