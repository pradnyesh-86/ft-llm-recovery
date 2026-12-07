#!/bin/bash
# Orchestrates one GKE comparison window after up.sh: apply manifests, wait for prep, let the in-cluster driver run until
# DRIVER_DONE or the driver deadline, collect evidence, then ALWAYS run down.sh (the separate 16:05Z watchdog is a backstop).
set -uo pipefail
[ -n "${GCLOUD_BIN:-}" ] && export PATH=$GCLOUD_BIN:$PATH; export USE_GKE_GCLOUD_AUTH_PLUGIN=True
ROOT=${FTLLM_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}; RUN=${RUN:?}; OUT=$ROOT/results/$RUN
export KUBECONFIG=$OUT/raw/kubeconfig; K="kubectl -n ftllm"
log(){ echo "$(date -u +%FT%TZ) $*" | tee -a $OUT/raw/run.log; }
collect(){
  log "collect"; mkdir -p $OUT/raw/cluster
  $K get pods -o wide > $OUT/raw/cluster/pods.txt 2>&1; $K get events --sort-by=.lastTimestamp > $OUT/raw/cluster/events.txt 2>&1
  kubectl get nodes -o json > $OUT/raw/cluster/nodes.json 2>&1
  $K logs driver > $OUT/raw/cluster/driver.log 2>&1; $K logs job/prep > $OUT/raw/cluster/prep.log 2>&1
  for p in $($K get pods -o name 2>/dev/null); do $K logs $p --all-containers > $OUT/raw/cluster/$(basename $p).log 2>&1; done
  $K exec driver -- tar -C /host/results -cf - $RUN 2>/dev/null | tar -C $OUT/raw -xf - && log "results copied: $(ls $OUT/raw/$RUN 2>/dev/null | wc -l) files"
}
trap 'collect; RUN=$RUN $ROOT/experiments/gke_compare/down.sh' EXIT
until grep -q "up done" $OUT/raw/up.log 2>/dev/null; do
  if ! pgrep -f 'gke_compare/up2.sh' >/dev/null; then log "up.sh not running and not done"; exit 4; fi; sleep 10; done
B=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json'))['bucket'])")
NR=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json'))['node_ready_unix'])"); ACC=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json'))['accel'])")
RUN_MIN=${RUN_MIN:-45}; DEADLINE=$((NR + RUN_MIN*60)); log "GPU $ACC ready at $NR; driver deadline $DEADLINE (node_ready+$RUN_MIN min), hard stop by watch.sh (HARD_MIN)"
python3 $ROOT/experiments/gke_compare/render.py $RUN $B $DEADLINE $ACC 1 > $OUT/raw/manifests.json
log "apply"; kubectl apply -f $OUT/raw/manifests.json >> $OUT/raw/run.log 2>&1 || { log "apply failed"; exit 5; }
log "wait prep"; $K wait --for=condition=complete job/prep --timeout=1200s >> $OUT/raw/run.log 2>&1 || { log "prep failed"; exit 6; }
log "prep ok; driver running"
# Batch-invariant mode may be unsupported on older GPUs (T4): if a vLLM worker crash-loops, re-render without it and record that.
for i in $(seq 1 40); do
  if $K get pods -l app=dynamo-worker -o jsonpath='{.items[*].status.containerStatuses[*].restartCount}' 2>/dev/null | tr ' ' '\n' | awk '$1>=2{f=1} END{exit !f}'; then
    log "dynamo-worker restarting >=2x: falling back to VLLM_BATCH_INVARIANT=0"; $K logs -l app=dynamo-worker --tail=60 > $OUT/raw/invariant-failure.log 2>&1
    python3 $ROOT/experiments/gke_compare/render.py $RUN $B $DEADLINE $ACC 0 > $OUT/raw/manifests-noinv.json; $K delete pod driver --grace-period=0 >> $OUT/raw/run.log 2>&1
    kubectl apply -f $OUT/raw/manifests-noinv.json >> $OUT/raw/run.log 2>&1; $K delete pods -l app=dynamo-worker --grace-period=0 >> $OUT/raw/run.log 2>&1; break; fi
  $K get pods -l app=dynamo-worker -o jsonpath='{.items[*].status.containerStatuses[*].ready}' 2>/dev/null | grep -q 'true true' && break
  sleep 15; done
while [ $(date -u +%s) -lt $((${DEADLINE%.*} + 240)) ]; do
  $K logs driver 2>/dev/null | grep -q DRIVER_DONE && { log "driver done"; break; }
  sleep 15; done
log "end of driver wait"
