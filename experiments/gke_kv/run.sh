#!/bin/bash
# One GKE KV-restore window: wait for up2.sh (cluster + GPU pool), upload the committed guest tree, apply, wait prep, let the
# in-cluster driver run until DRIVER_DONE or the deadline, collect evidence, then ALWAYS run gke_compare/down.sh.
# watch.sh (separate process) is the hard-stop backstop.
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
  $K exec driver -- tar -C /host/results -cf - $RUN 2>/dev/null | tar -C $OUT/raw -xf - && log "results copied: $(find $OUT/raw/$RUN -type f 2>/dev/null | wc -l) files"
  $K exec driver -- tar -C /host/trials -cf - $RUN 2>/dev/null | (mkdir -p $OUT/raw/trials && tar -C $OUT/raw/trials -xf -) && log "trial dirs copied: $(find $OUT/raw/trials -type f 2>/dev/null | wc -l) files"
}
trap 'collect; RUN=$RUN $ROOT/experiments/gke_compare/down.sh' EXIT
until grep -q "up done" $OUT/raw/up.log 2>/dev/null; do
  if ! pgrep -f 'gke_compare/up2.sh' >/dev/null; then log "up2.sh not running and not done"; exit 4; fi; sleep 10; done
B=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json'))['bucket'])")
NR=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json'))['node_ready_unix'])")
RUN_MIN=${RUN_MIN:-120}; DEADLINE=$((NR + RUN_MIN*60)); log "GPU ready at $NR; driver deadline $DEADLINE (node_ready+$RUN_MIN min)"
FT=$(git -C $ROOT rev-parse HEAD); git -C $ROOT archive --format=tar HEAD:experiments/aws_k8s/guest > $OUT/raw/guest.tar
GS=$(shasum -a 256 $OUT/raw/guest.tar | cut -d' ' -f1); log "guest.tar from ft-llm $FT sha256 $GS"
gcloud storage cp $OUT/raw/guest.tar gs://$B/guest.tar >> $OUT/raw/run.log 2>&1 || { log "guest upload failed"; exit 5; }
python3 $ROOT/experiments/gke_kv/render.py $RUN $B $DEADLINE $GS > $OUT/raw/manifests.json || { log "render failed"; exit 5; }
log "apply"; kubectl apply -f $OUT/raw/manifests.json >> $OUT/raw/run.log 2>&1 || { log "apply failed"; exit 5; }
log "wait prep"; $K wait --for=condition=complete job/prep --timeout=1500s >> $OUT/raw/run.log 2>&1 || { log "prep failed"; $K logs job/prep --tail=40 >> $OUT/raw/run.log 2>&1; exit 6; }
log "prep ok; driver running"
while [ $(date -u +%s) -lt $((DEADLINE + 300)) ]; do
  $K logs driver 2>/dev/null | grep -q DRIVER_DONE && { log "driver done"; break; }
  $K get pod driver -o jsonpath='{.status.phase}' 2>/dev/null | grep -qE 'Failed|Succeeded' && { log "driver pod ended"; break; }
  sleep 15; done
log "end of driver wait"
