#!/bin/bash
# Hard stop: node_ready_unix + 60 min (or ABS_STOP_UNIX), whichever first; then down.sh. Also fires if acquisition ended without a GPU.
ROOT=${FTLLM_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}; RUN=${RUN:?}; OUT=$ROOT/results/$RUN; ABS=${ABS_STOP_UNIX:?}
while true; do
  now=$(date -u +%s); [ -f $OUT/raw/down.log ] && grep -q "final inventory" $OUT/raw/down.log && { echo "down already completed"; exit 0; }
  NR=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json')).get('node_ready_unix',''))" 2>/dev/null)
  H=${HARD_MIN:-60}; stop=$ABS; [ -n "$NR" ] && [ $((NR+H*60)) -lt $stop ] && stop=$((NR+H*60))
  [ $now -ge $stop ] && { echo "HARD STOP reached ($(date -u +%T)): down.sh"; RUN=$RUN $ROOT/experiments/gke_compare/down.sh; exit 0; }
  sleep 15
done
