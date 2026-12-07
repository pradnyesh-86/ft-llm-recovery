#!/usr/bin/env bash
# One entry point for the whole project. Usage: ./run.sh <command>   (./run.sh help lists the commands)
set -euo pipefail
cd "$(dirname "$0")"
if [ -f .env ]; then set -a; . ./.env; set +a; fi

SHA_RECOVERY=14cd597d4fba1aaba8526423d34da53ba2a844ef441e56c6516b28ff1bb2e740
COORD_DIR=${COORD_BIN_DIR:-build/coordinators}
PY=

die()  { echo "error: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "$1 not found. $2"; }
confirm() {
  [ "${ASSUME_YES:-0}" = 1 ] && return 0
  read -r -p "$1 creates billable cloud resources and tears them down when it ends. Continue? [y/N] " a
  [ "$a" = y ] || [ "$a" = Y ] || die "cancelled"
}
check_python() {  # first of $PYTHON, python3, python3.14 ... python3.10 that is 3.10 or newer
  [ -n "$PY" ] && return 0
  local p
  for p in ${PYTHON:-} python3 python3.14 python3.13 python3.12 python3.11 python3.10; do
    if command -v "$p" >/dev/null 2>&1 && "$p" -c 'import sys; sys.exit(sys.version_info < (3, 10))' 2>/dev/null; then PY=$p; return 0; fi
  done
  die "Python 3.10 or newer not found (install it, or set PYTHON=/path/to/python3)"
}
need_build() { [ -f "$COORD_DIR/coordinator-linux-amd64.recovery" ] || die "coordinator binaries missing: run ./run.sh build"; }
stamp() { date -u +%Y%m%dT%H%MZ; }

cmd_setup() {
  check_python; need git "Install git."
  [ -x .venv/bin/python ] || "$PY" -m venv .venv
  .venv/bin/python -m pip install --quiet --upgrade pip
  .venv/bin/python -m pip install --quiet -r requirements.txt
  echo "setup done: .venv with $(.venv/bin/python -m pip show modal | grep '^Version' | sed 's/Version: /modal /')"
}

cmd_build() {
  need git "Install git."; need go "Install Go 1.21 or newer (it downloads the pinned Go 1.27.4 toolchain itself)."
  coordinator/build.sh
}

cmd_test() {
  check_python
  local fx=(AWS_REGION=eu-north-1 AWS_ACCOUNT_ID=000000000000 AWS_PROFILE=default)  # fixed test fixtures
  env "${fx[@]}" "$PY" -B -m unittest experiments/aws_k8s/test_metrics.py experiments/aws_k8s/test_build_bundle.py
  (cd experiments/aws_k8s/infra && env "${fx[@]}" "$PY" -B -m unittest discover -p 'test_*.py')
  (cd experiments/aws_k8s/guest && "$PY" -B -m unittest discover -p 'test_*.py')
  local src=${LLMD_SRC_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ft-llm-recovery/src}/recovery
  if [ -d "$src" ]; then
    need go "Install Go 1.21 or newer."
    (cd "$src" && GOTOOLCHAIN=go1.27.4 go test ./pkg/coordinator/... ./cmd/coordinator/...)
  else
    echo "skipping Go tests: run ./run.sh build first"
  fi
}

cmd_analyse() { check_python; "$PY" experiments/analysis/summarize.py "$@"; }

cmd_aws() {
  check_python; need_build; need "${AWS_CLI:-aws}" "Install AWS CLI v2."
  for v in AWS_ACCOUNT_ID FT_AMI_ID FT_SUBNET_ID FT_VPC_ID; do [ -n "${!v:-}" ] || die "set $v in .env (see .env.example)"; done
  "${AWS_CLI:-aws}" sts get-caller-identity --profile "${AWS_PROFILE:-default}" --region "${AWS_REGION:-eu-north-1}" >/dev/null \
    || die "AWS credentials for profile ${AWS_PROFILE:-default} are not valid (aws configure / aws sso login)"
  confirm "AWS (one m7i-flex.large per run; the controller caps each run at US\$5 and 60 min)"
  experiments/aws_k8s/repeat_series.sh "${AWS_RUNS:-1}" "${AWS_LABEL:-short}"
}

gke_window() {  # gke_window <run suffix> <driver script> <driver minutes> <hard-stop minutes>
  check_python; need_build; need gcloud "Install the Google Cloud SDK."; need kubectl "gcloud components install kubectl"
  need gke-gcloud-auth-plugin "gcloud components install gke-gcloud-auth-plugin"
  [ -n "${GCP_PROJECT:-}" ] || die "set GCP_PROJECT in .env"
  gcloud auth list --filter=status:ACTIVE --format='value(account)' | grep -q . || die "no active gcloud account (gcloud auth login)"
  confirm "GKE (one zonal cluster with one GPU node, hard stop after HARD_MIN minutes)"
  export RUN; RUN=$(stamp)-$1; export COORD_REV=recovery COORD_SHA=$SHA_RECOVERY
  local now; now=$(date -u +%s); mkdir -p "results/$RUN/raw"
  ACQUIRE_UNTIL_UNIX=$((now + ${GKE_ACQUIRE_MIN:-120} * 60)) nohup experiments/gke_compare/up2.sh > "results/$RUN/raw/up2.out" 2>&1 &
  sleep 20
  HARD_MIN=$4 ABS_STOP_UNIX=$((now + (${GKE_ACQUIRE_MIN:-120} + $4) * 60)) nohup experiments/gke_compare/watch.sh > "results/$RUN/raw/watch.out" 2>&1 &
  RUN_MIN=$3 "$2"
  echo "run finished: results/$RUN (final inventory in results/$RUN/raw/final-inventory.txt)"
}
cmd_gke()    { gke_window gke-compare experiments/gke_compare/run.sh "${GKE_RUN_MIN:-150}" "${GKE_HARD_MIN:-180}"; }
cmd_gke_kv() { gke_window gke-kv experiments/gke_kv/run.sh "${GKE_RUN_MIN:-120}" "${GKE_HARD_MIN:-150}"; }

modal_ready() {
  check_python; need_build
  [ -x .venv/bin/modal ] || die "run ./run.sh setup first"
  .venv/bin/modal profile current >/dev/null 2>&1 || [ -n "${MODAL_TOKEN_ID:-}" ] || die "Modal is not configured (.venv/bin/modal setup)"
}
cmd_modal() {
  modal_ready; confirm "Modal (one A10 GPU container)"; "$PY" experiments/fetch_model.py
  .venv/bin/modal run experiments/modal_gpu/app.py --n "${MODAL_N:-10}" --gpu A10 --prefix 16,512,2048 --reps 5 --label a10
}
cmd_modal_dynamo() {
  modal_ready; confirm "Modal (one A10 GPU container)"; "$PY" experiments/fetch_model.py
  .venv/bin/modal run experiments/modal_dynamo/app.py --n "${MODAL_N:-10}" --prompt-spec prompts/long512.json --invariant
}

cmd_teardown() {
  check_python; local found=0
  for r in results/*/raw/resources.json; do
    [ -f "$r" ] || continue; local run; run=$(basename "$(dirname "$(dirname "$r")")")
    grep -q "final inventory" "results/$run/raw/down.log" 2>/dev/null && continue
    found=1; echo "GKE: deleting resources of $run"; RUN=$run experiments/gke_compare/down.sh
  done
  for s in results/*-aws-k8s-*/infra/state.json; do
    [ -f "$s" ] || continue; local run; run=$(dirname "$(dirname "$s")")
    "$PY" -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1])).get("clean") else 1)' "$s" && continue
    found=1; echo "AWS: cleanup and inventory of $run"
    "$PY" -B experiments/aws_k8s/infra/controller.py --run-dir "$run" cleanup --parent-authorized || true
    "$PY" -B experiments/aws_k8s/infra/controller.py --run-dir "$run" inventory --parent-authorized --label manual || true
  done
  [ $found = 1 ] || echo "nothing to tear down (Modal runs leave no resources)"
}

cmd_all() { cmd_setup; cmd_build; cmd_test; cmd_analyse; }

cmd_help() {
  cat <<'EOF'
Usage: ./run.sh <command>
  setup         create .venv and install requirements.txt
  build         build and verify the two coordinator binaries (build/coordinators/)
  test          offline Python and Go tests
  analyse       summarise all runs under results/ (results/summary/)
  aws           AWS: k3s on one EC2 instance, Pod-deletion trials      (billable)
  gke           GKE: ours vs Dynamo vs stock llm-d vs client retry      (billable)
  gke-kv        GKE: KV restore vs recompute on a GPU                   (billable)
  modal         Modal: KV restore vs recompute, process crash           (billable)
  modal-dynamo  Modal: ours vs Dynamo, process crash                    (billable)
  teardown      delete leftover GKE/AWS resources of any run under results/
  all           setup, build, test, analyse (no cloud resources)
EOF
}

c=${1:-help}; [ $# -gt 0 ] && shift
case "$c" in
  setup|build|test|analyse|aws|gke|modal|teardown|all|help) "cmd_$c" "$@" ;;
  gke-kv) cmd_gke_kv ;; modal-dynamo) cmd_modal_dynamo ;;
  *) cmd_help; exit 2 ;;
esac
