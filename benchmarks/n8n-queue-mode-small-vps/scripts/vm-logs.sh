#!/usr/bin/env bash
# VM-side: dump logs of all running containers of current project into results/logs/<label>-<container>.log
# Usage: vm-logs.sh <compose-file.yml> <label>
set -eu
cd ~/lab/experiments/ART-024
CFG="$1"; LABEL="$2"
mkdir -p results/logs
for c in $(docker compose --env-file .env -f "compose/$CFG" ps -q); do
  name=$(docker inspect --format '{{.Name}}' "$c" | sed 's|^/||')
  docker logs "$c" > "results/logs/$LABEL-$name.log" 2>&1 || true
done
echo "logs dumped for $LABEL"
ls results/logs/ | grep "$LABEL" | head -20
