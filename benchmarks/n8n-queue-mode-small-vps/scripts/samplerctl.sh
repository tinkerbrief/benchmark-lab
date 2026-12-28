#!/usr/bin/env bash
# usage: samplerctl.sh start|stop|status <label>
set -u
cd ~/lab/experiments/ART-024
ACTION="$1"; LABEL="${2:-run}"
PIDFILE="results/.sampler-$LABEL.pid"
case "$ACTION" in
  start)
    nohup bash scripts/sample-resources.sh "results/$LABEL-resources.csv" > "logs/$LABEL-sampler.log" 2>&1 &
    echo $! > "$PIDFILE"
    echo "sampler started pid=$(cat $PIDFILE) label=$LABEL"
    ;;
  stop)
    if [ -f "$PIDFILE" ]; then kill "$(cat $PIDFILE)" 2>/dev/null; sleep 1; rm -f "$PIDFILE"; fi
    pkill -f sample-resources.sh 2>/dev/null || true
    echo "sampler stopped label=$LABEL"; wc -l "results/$LABEL-resources.csv" || true
    ;;
  status)
    docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' || true
    ;;
esac
