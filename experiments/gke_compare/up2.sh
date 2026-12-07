#!/bin/bash
# GKE "any available GPU" acquisition.
# 1) cluster with a small CPU default pool (no GPU; fast, no stockout), 2) loop over GPU candidates with a fast-failing
# Compute Engine probe VM (stockout returns in seconds), 3) on the first success delete the probe and create the
# GPU node pool "gpu" in that zone. Writes resources.json incl. accel/zone/node_ready_unix. Acquisition gives up at
# ACQUIRE_UNTIL_UNIX. The 60-min run window starts at node_ready_unix (watchdog in watch.sh).
set -uo pipefail
[ -n "${GCLOUD_BIN:-}" ] && export PATH=$GCLOUD_BIN:$PATH
ROOT=${FTLLM_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}; RUN=${RUN:?}; OUT=$ROOT/results/$RUN; P=${GCP_PROJECT:?set GCP_PROJECT}; R=${GKE_REGION:-europe-west1}; HOME_ZONE=${GKE_ZONE:-europe-west1-b}
UNTIL=${ACQUIRE_UNTIL_UNIX:?}
rid=$(echo $RUN | tr 'A-Z' 'a-z' | cut -c1-14); CL=ftllm-$rid; BUCKET=ftllm-gke-$rid-$RANDOM; PROBE=ftllm-probe-$rid
mkdir -p $OUT/raw; export KUBECONFIG=$OUT/raw/kubeconfig USE_GKE_GCLOUD_AUTH_PLUGIN=True
res(){ python3 - "$@" <<'EOF'
import json,sys,pathlib
p=pathlib.Path(sys.argv[1]); d=json.loads(p.read_text()) if p.exists() else {}
for kv in sys.argv[2:]: k,v=kv.split('=',1); d[k]=v
p.write_text(json.dumps(d))
EOF
}
RJ=$OUT/raw/resources.json; res $RJ cluster=$CL bucket=$BUCKET project=$P zone=$HOME_ZONE probe=$PROBE
log(){ echo "$(date -u +%FT%TZ) $*" | tee -a $OUT/raw/up.log; }
log "create cluster $CL ($HOME_ZONE, CPU default pool)"
gcloud container clusters create $CL --project $P --zone $HOME_ZONE --node-locations $HOME_ZONE --num-nodes 1 --machine-type e2-standard-2 \
  --disk-type pd-standard --disk-size 50 --release-channel regular --logging=SYSTEM --monitoring=SYSTEM --no-enable-insecure-kubelet-readonly-port \
  --labels ft-run=$rid --quiet >> $OUT/raw/up.log 2>&1 || { log "cluster create failed"; exit 3; }
gcloud container clusters get-credentials $CL --project $P --zone $HOME_ZONE >> $OUT/raw/up.log 2>&1
log "bucket $BUCKET"
gcloud storage buckets create gs://$BUCKET --project $P --location $R --uniform-bucket-level-access --quiet >> $OUT/raw/up.log 2>&1
CB=${COORD_BIN_DIR:-$ROOT/build/coordinators}; CR=${COORD_REV:-recovery}; gcloud storage cp $CB/coordinator-linux-amd64.$CR gs://$BUCKET/coordinator-$CR >> $OUT/raw/up.log 2>&1
gcloud storage cp $CB/coordinator-upstream-linux-amd64.647ca7c gs://$BUCKET/coordinator-upstream-647ca7c >> $OUT/raw/up.log 2>&1
# candidates: accel zone machine provisioning
CANDS=${GPU_CANDIDATES:-"nvidia-l4:europe-west1-b:g2-standard-8:STANDARD nvidia-l4:europe-west1-c:g2-standard-8:STANDARD
nvidia-l4:europe-west1-b:g2-standard-8:SPOT nvidia-l4:europe-west1-c:g2-standard-8:SPOT
nvidia-tesla-t4:europe-west1-b:n1-standard-8:STANDARD nvidia-tesla-t4:europe-west1-c:n1-standard-8:STANDARD nvidia-tesla-t4:europe-west1-d:n1-standard-8:STANDARD"}
round=0
while [ $(date -u +%s) -lt $UNTIL ]; do
  round=$((round+1))
  for c in $CANDS; do
    IFS=: read A Z M PM <<< "$c"
    res $RJ probe_zone=$Z
    out=$(gcloud compute instances create $PROBE --project $P --zone $Z --machine-type $M --accelerator type=$A,count=1 \
      --maintenance-policy TERMINATE --provisioning-model $PM --no-address --boot-disk-size 20 --image-family cos-stable --image-project cos-cloud \
      --labels ft-run=$rid,ft-role=capacity-probe --quiet 2>&1); rc=$?
    echo "$out" | tail -2 >> $OUT/raw/up.log
    if [ $rc -ne 0 ]; then log "round $round probe $A $Z $PM: unavailable ($(echo "$out" | grep -oE 'ZONE_RESOURCE_POOL_EXHAUSTED|STOCKOUT|QUOTA[A-Z_]*|does not have enough resources|[A-Za-z]+Error' | head -1))"; continue; fi
    log "round $round probe $A $Z $PM: CREATED -> deleting probe, creating node pool"
    gcloud compute instances delete $PROBE --project $P --zone $Z --quiet >> $OUT/raw/up.log 2>&1
    sp=""; [ $PM = SPOT ] && sp="--spot"
    if gcloud container node-pools create gpu --cluster $CL --project $P --zone $HOME_ZONE --node-locations $Z --num-nodes 1 --machine-type $M $sp \
        --accelerator type=$A,count=1,gpu-driver-version=latest,gpu-sharing-strategy=time-sharing,max-shared-clients-per-gpu=4 \
        --disk-type pd-balanced --disk-size 150 --quiet >> $OUT/raw/up.log 2>&1; then
      res $RJ accel=$A gpu_zone=$Z machine=$M provisioning=$PM node_ready_unix=$(date -u +%s)
      kubectl get nodes -o wide >> $OUT/raw/up.log 2>&1
      log "up done accel=$A zone=$Z provisioning=$PM"; exit 0
    fi
    log "node pool create failed in $Z; deleting pool and continuing"
    gcloud container node-pools delete gpu --cluster $CL --project $P --zone $HOME_ZONE --quiet >> $OUT/raw/up.log 2>&1
  done
  sleep 60
done
log "acquisition gave up (no GPU capacity before ACQUIRE_UNTIL)"; exit 7
