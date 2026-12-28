#!/usr/bin/env bash
# ART-024 resource sampler (runs on the VM). Usage: sample-resources.sh <out.csv>
# Every 1s: one row per container from docker stats, plus a HOST row with mem/load.
set -u
OUT="$1"
echo "iso,container,cpu_percent,mem_usage,mem_percent,net_io,block_io,pids" > "$OUT"
while true; do
  TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}|{{.NetIO}}|{{.BlockIO}}|{{.PIDs}}' 2>/dev/null | while IFS= read -r line; do
    echo "$TS,$line" >> "$OUT"
  done
  MEMUSED=$(free -m | awk '/^Mem:/ {print $3}')
  MEMTOTAL=$(free -m | awk '/^Mem:/ {print $2}')
  LOAD1=$(awk '{print $1}' /proc/loadavg)
  echo "$TS,HOST,load1=${LOAD1},mem_used_MB=${MEMUSED}/${MEMTOTAL},,,," >> "$OUT"
  sleep 1
done
