#!/bin/bash
# One isolated AWS guest. Do not run on workstation. No inbound access, no AWS CLI, no guest role.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
ROOT="$PWD"; export ROOT
[[ $(uname -m) == x86_64 && -e /etc/system-release ]] || exit 64
mark() { printf 'FTK8S_STAGE:%s\n' "$1" >/dev/console; }
stage=preflight
trap 'rc=$?; if test "$rc" -ne 0; then printf "FTK8S_ERROR:%s:%s:%s\n" "$stage" "$rc" "$LINENO" >/dev/console; fi' EXIT
mark preflight
python3 -BS - <<'PY'
import json,sys
try:
    import trials
    from pathlib import Path
    assert sys.version_info >= (3,9) and trials.client.load_config()["run_id"] and len(trials.client.PINNED_REF)==20 and trials.client.REF is None and trials.hashlib.sha256((trials.ROOT/"coordinator-linux-amd64").read_bytes()).hexdigest()==trials.SHA, 'preflight assertion'
except BaseException as e:
    # Make preflight failures diagnosable from the serial console (stdout/stderr go to /dev/null).
    with open('/dev/console','w') as f:
        print('FTK8S_DATA:'+json.dumps({'preflight':{'pass':False,'error':type(e).__name__,'reason':str(e)[:120]}},separators=(',',':')),file=f,flush=True)
    raise SystemExit(1)
PY
mark runtime; stage=runtime
dnf -qy --setopt=retries=1 install docker
systemctl start docker
python3 - <<'PY'
import json,hashlib,subprocess as s,pathlib
p=json.load(open('guest-pins.json')); dest=pathlib.Path('/usr/local/bin/k3s'); assert not dest.exists(); s.run(['curl','-fsSL','--proto','=https','--proto-redir','=https','--max-time','180',p['k3s_url'],'-o',str(dest)],check=True);assert hashlib.sha256(dest.read_bytes()).hexdigest()==p['k3s_sha256'].split(':')[1];dest.chmod(0o755)
PY
stage=kubernetes; mark kubernetes
systemd-run --unit=ft-kube --property=Delegate=yes /usr/local/bin/k3s server --write-kubeconfig-mode=600 --disable=traefik,servicelb,metrics-server,local-storage --disable-cloud-controller
K=/usr/local/bin/k3s; for i in $(seq 1 90); do "$K" kubectl get nodes -o name 2>/dev/null | grep -q 'node/' && break; sleep 2; done
"$K" kubectl wait --for=condition=Ready nodes --all --timeout=140s
stage=model; mark model
mkdir -p /opt/ft/model
python3 - <<'PY'
import json,pathlib,subprocess as s,hashlib
m=json.load(open('model-manifest.json'));p=pathlib.Path('/opt/ft/model');
for f in m['files']:
 t=p/f['path']; assert t.parent==p and not t.exists(); url='https://huggingface.co/'+m['repository']+'/resolve/'+m['revision']+'/'+f['path'];s.run(['curl','-fsSL','--proto','=https','--proto-redir','=https','--max-time','360',url,'-o',str(t)],check=True);sh=hashlib.sha256();
 with t.open('rb') as fd:
  for b in iter(lambda:fd.read(1048576),b''):sh.update(b)
 assert t.stat().st_size==f['size_bytes'] and sh.hexdigest()==f['sha256'];t.chmod(0o444)
p.chmod(0o755)
PY
stage=image;mark image
base=$(python3 -c 'import json;print(json.load(open("guest-pins.json"))["base"])')
DOCKER_BUILDKIT=0 docker build --build-arg "BASE=$base" --tag ftqwen:run image
# Record the digest resolved in the actual node; refuse network-time model/image pulls in experiment Pods.
docker save ftqwen:run | "$K" ctr images import -
"$K" ctr images list >/var/tmp/ft-image-list
stage=experiment;mark experiment
python3 "$ROOT/trials.py"
mark complete
