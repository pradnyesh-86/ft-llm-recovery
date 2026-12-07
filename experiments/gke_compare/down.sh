#!/bin/bash
# Deletes everything up.sh created for RUN and verifies an empty inventory (clusters, VMs, disks, buckets with the run label/name).
set -uo pipefail
[ -n "${GCLOUD_BIN:-}" ] && export PATH=$GCLOUD_BIN:$PATH
ROOT=${FTLLM_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}; RUN=${RUN:?}; OUT=$ROOT/results/$RUN; P=$(python3 -c "import json;print(json.load(open('$OUT/raw/resources.json'))['project'])")
R=$OUT/raw/resources.json; CL=$(python3 -c "import json;print(json.load(open('$R'))['cluster'])"); B=$(python3 -c "import json;print(json.load(open('$R'))['bucket'])")
Z=$(python3 -c "import json;print(json.load(open('$R')).get('zone','europe-west1-b'))")
log(){ echo "$(date -u +%FT%TZ) $*" | tee -a $OUT/raw/down.log; }
log "delete cluster $CL ($Z)"; gcloud container clusters delete $CL --project $P --zone $Z --quiet >> $OUT/raw/down.log 2>&1 || log "cluster delete returned non-zero"
PR=$(python3 -c "import json;print(json.load(open('$R')).get('probe',''))"); PZ=$(python3 -c "import json;print(json.load(open('$R')).get('probe_zone',''))")
if [ -n "$PR" ] && [ -n "$PZ" ]; then gcloud compute instances delete $PR --project $P --zone $PZ --quiet >> $OUT/raw/down.log 2>&1 && log "probe VM deleted"; fi
log "delete bucket $B"; gcloud storage rm -r gs://$B --quiet >> $OUT/raw/down.log 2>&1 || log "bucket delete returned non-zero"
sleep 20
{ echo "clusters:"; gcloud container clusters list --project $P --format="value(name,location,status)";
  echo "instances:"; gcloud compute instances list --project $P --format="value(name,zone,status)";
  echo "disks:"; gcloud compute disks list --project $P --format="value(name,zone,sizeGb)";
  echo "buckets:"; gcloud storage buckets list --project $P --format="value(name)";
  echo "addresses:"; gcloud compute addresses list --project $P --format="value(name)"; } > $OUT/raw/final-inventory.txt 2>&1
cat $OUT/raw/final-inventory.txt | tee -a $OUT/raw/down.log
n=$(grep -cv -E '^(clusters|instances|disks|buckets|addresses):$' $OUT/raw/final-inventory.txt); log "final inventory non-header lines: $n"
