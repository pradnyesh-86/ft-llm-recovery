#!/usr/bin/env bash
# Repeated AWS runs: run the pinned guest N times, one EC2 instance at a time, each in a fresh 60-min window
# (start=now, cleanup +45 min, hard stop +60 min; 1x m7i-flex.large, <=US$5 per run). Stops at the first failure.
#
#   experiments/aws_k8s/repeat_series.sh <N> <label>
#
# Env: AWS_PROFILE, AWS_REGION, AWS_ACCOUNT_ID, FT_AMI_ID, FT_SUBNET_ID, FT_VPC_ID (see .env.example),
#      MAX_FAULTS (designated Pod deletions per run, default 6), PROMPT_SPEC (e.g. prompts/long512.json),
#      AUTHORITY (free text recorded in each run-bounds.json), ALLOW_UNPUSHED=1 (allow an unpushed commit).
# Needs build/coordinators/ from coordinator/build.sh.
set -u
cd "$(dirname "$0")/../.."
N=$1; LABEL=$2; MAXF=${MAX_FAULTS:-6}; FT=$(git rev-parse HEAD); mkdir -p results; LOG=results/aws-series-$LABEL.log
AWSCLI=${AWS_CLI:-aws}; REGION=${AWS_REGION:-eu-north-1}
[ -z "$(git status --porcelain -- experiments/aws_k8s)" ] || { echo "experiments/aws_k8s has uncommitted changes" | tee -a $LOG; exit 2; }
echo "series start $(date -u +%FT%TZ) N=$N commit=$FT max_faults=$MAXF" >> $LOG
for i in $(seq 1 $N); do
  $AWSCLI sts get-caller-identity --profile "${AWS_PROFILE:-default}" --region $REGION >/dev/null 2>&1 || { echo "run $i: AWS session invalid, stopping" | tee -a $LOG; exit 3; }
  TS=$(date -u +%Y%m%dT%H%MZ); R=results/$TS-aws-k8s-$LABEL; [ -e $R ] && { sleep 61; TS=$(date -u +%Y%m%dT%H%MZ); R=results/$TS-aws-k8s-$LABEL; }
  mkdir -p $R
  python3 - $R $TS "$LABEL" $i $N $MAXF "${PROMPT_SPEC:-}" "$REGION" <<'EOF'
import json, os, sys, datetime as d
r, ts, label, i, n, maxf, spec, region = sys.argv[1:]
s = d.datetime.strptime(ts, '%Y%m%dT%H%MZ').replace(tzinfo=d.timezone.utc)
auth = os.environ.get('AUTHORITY') or 'run %s/%s of series %s%s' % (i, n, label, ', prompt spec ' + spec if spec else '')
json.dump({'authority': auth, 'run_id': 'ft-llm-k8s-' + ts.lower(), 'region': region, 'instance_type': 'm7i-flex.large',
           'max_ec2': 1, 'max_usd': 5, 'max_faults': int(maxf), 'start_utc': s.isoformat(),
           'cleanup_by_utc': (s + d.timedelta(minutes=45)).isoformat(), 'hard_stop_utc': (s + d.timedelta(minutes=60)).isoformat()},
          open(r + '/run-bounds.json', 'w'), indent=2)
EOF
  chmod 444 $R/run-bounds.json
  python3 -B experiments/aws_k8s/build_bundle.py --run-dir $R --commit $FT ${PROMPT_SPEC:+--prompt-spec $PROMPT_SPEC} ${ALLOW_UNPUSHED:+--allow-unpushed} > $R/build.log 2>&1 || { echo "run $i $R: bundle build failed (see $R/build.log)" | tee -a $LOG; exit 4; }
  SHA=$(python3 -c "import json;print(json.load(open('$R/manifest.json'))['coordinator']['sha256'])")
  python3 -B experiments/aws_k8s/infra/controller.py --run-dir $R pack $R/bundle --coordinator-sha256 $SHA > $R/pack.log 2>&1 || { echo "run $i $R: pack failed" | tee -a $LOG; exit 5; }
  mkdir -p $R/raw; date -u +%FT%TZ > $R/raw/controller-start.txt
  python3 -B experiments/aws_k8s/infra/controller.py --run-dir $R run --parent-authorized > $R/raw/controller-stdout.log 2> $R/raw/controller-stderr.log; RC=$?
  echo "exit=$RC at $(date -u +%FT%TZ)" >> $R/raw/controller-start.txt
  if [ -f $R/raw/guest-data.jsonl ]; then
    python3 -B experiments/aws_k8s/repair_console.py --run-dir $R > $R/raw/repair.log 2>&1
    G=$R/raw/guest-data.repaired.jsonl; [ -f $G ] || G=$R/raw/guest-data.jsonl
    python3 -B experiments/aws_k8s/metrics.py --guest-data $G --out-dir $R/evidence/metrics > $R/raw/metrics.log 2>&1
  fi
  echo "run $i $R rc=$RC $(tail -c 300 $R/raw/controller-stdout.log | tr '\n' ' ') | $(cat $R/raw/metrics.log 2>/dev/null | tail -1)" | tee -a $LOG
  [ $RC -eq 0 ] || { echo "stopping after failure" | tee -a $LOG; exit 6; }
  grep -q '"final_inventory_zero": true' $R/raw/controller-stdout.log || { echo "inventory not zero, stopping" | tee -a $LOG; exit 7; }
  [ $i -lt $N ] && sleep 61
done
echo "series end $(date -u +%FT%TZ)" >> $LOG
