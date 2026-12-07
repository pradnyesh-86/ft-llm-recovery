"""Render the GKE comparison manifests (JSON List) for one run. Usage: render.py RUN BUCKET DEADLINE_UNIX > manifests.json"""
import json, os, pathlib, re, sys

HERE = pathlib.Path(__file__).resolve().parent; ROOT = HERE.parents[1]
RUN, BUCKET, DEADLINE = sys.argv[1], sys.argv[2], sys.argv[3]
ACCEL = sys.argv[4] if len(sys.argv) > 4 else 'nvidia-l4'
INVARIANT = (sys.argv[5] if len(sys.argv) > 5 else '1') == '1'
NS = 'ftllm'
IMAGE = 'nvcr.io/nvidia/ai-dynamo/vllm-runtime:1.7.0@sha256:6a5ca6d48f1c9c39b0409c4e1620daa88afa561121808df319c0e4f7c8498da4'
COORD_REV = os.environ.get('COORD_REV', 'recovery')  # suffix of the coordinator binary uploaded by up2.sh
COORD_SHA = os.environ.get('COORD_SHA', '14cd597d4fba1aaba8526423d34da53ba2a844ef441e56c6516b28ff1bb2e740')  # coordinator/build.sh output
PHASES = os.environ.get('PHASES', 'dynamo,ftllm,u0,c0')
U0_SHA = 'a83461694a557f5a2d1f41797ce935d4051f7c2bf96cf197f17bc32f686e6e12'  # STOCK llm-d-router 647ca7ca, linux/amd64 (U0 arm, same binary as AWS)
N = {k: os.environ.get(k, v) for k, v in {'N_DYNAMO': '8', 'N_FTLLM': '8', 'N_U0': '8', 'N_C0': '4'}.items()}; FAULTS = 'delete,kill'
SRC = (ROOT / 'experiments/aws_k8s/guest/image/service.py').read_text()
REV = re.search(r"^REV = '([0-9a-f]{40})'", SRC, re.M).group(1)
FILES = eval(re.search(r'^FILES = (\{.*\})', SRC, re.M).group(1))
PROMPT = (ROOT / 'experiments/aws_k8s/guest/prompts/long512.json').read_text()
TOL = [{'key': 'nvidia.com/gpu', 'operator': 'Exists', 'effect': 'NoSchedule'}]
ROOT_SC = {'runAsUser': 0, 'runAsGroup': 0}  # NGC image runs as a non-root user; hostPath /var/lib/ftllm is root-owned (20261128T1710Z prep EACCES)
POOL = {'cloud.google.com/gke-nodepool': 'gpu'}  # every pod on the GPU node: hostPath model/results are shared
HOST = {'name': 'host', 'hostPath': {'path': '/var/lib/ftllm', 'type': 'DirectoryOrCreate'}}
MODELVOL = {'name': 'model', 'hostPath': {'path': '/var/lib/ftllm/model', 'type': 'DirectoryOrCreate'}}
VLLM_FLAGS = ['--model', '/model', '--served-model-name', 'Qwen/Qwen3-0.6B', '--enforce-eager', '--max-model-len', '2048',
              '--max-num-seqs', '1', '--gpu-memory-utilization', '0.30']
if ACCEL == 'nvidia-tesla-t4': VLLM_FLAGS += ['--dtype', 'half']  # Turing has no bf16
INV = ([{'name': 'VLLM_BATCH_INVARIANT', 'value': '1'}] if INVARIANT else []) + [{'name': 'HF_HUB_OFFLINE', 'value': '1'}]
WAIT_MODEL = {'name': 'wait-model', 'image': IMAGE, 'command': ['bash', '-c', 'until [ -f /host/model/.ready ]; do sleep 2; done'],
              'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}

PREP = r'''
import hashlib, json, pathlib, urllib.request
from huggingface_hub import snapshot_download
FILES = %s; REV = %r; BUCKET = %r; COORD_SHA = %r; U0_SHA = %r; COORD_REV = %r
m = pathlib.Path('/host/model'); m.mkdir(parents=True, exist_ok=True)
snapshot_download('Qwen/Qwen3-0.6B', revision=REV, local_dir=str(m), allow_patterns=list(FILES))
sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
bad = {f: sha(m / f) for f in FILES if sha(m / f) != FILES[f]}
assert not bad, 'model sha mismatch %%s' %% bad
tok = json.load(urllib.request.urlopen(urllib.request.Request('http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token', headers={'Metadata-Flavor': 'Google'})))['access_token']
b = urllib.request.urlopen(urllib.request.Request('https://storage.googleapis.com/storage/v1/b/%%s/o/coordinator-%%s?alt=media' %% (BUCKET, COORD_REV), headers={'Authorization': 'Bearer ' + tok})).read()
assert hashlib.sha256(b).hexdigest() == COORD_SHA, 'coordinator sha mismatch'
u = urllib.request.urlopen(urllib.request.Request('https://storage.googleapis.com/storage/v1/b/%%s/o/coordinator-upstream-647ca7c?alt=media' %% BUCKET, headers={'Authorization': 'Bearer ' + tok})).read()
assert hashlib.sha256(u).hexdigest() == U0_SHA, 'upstream coordinator sha mismatch'
d = pathlib.Path('/host/bin'); d.mkdir(exist_ok=True); (d / 'coordinator').write_bytes(b); (d / 'coordinator-upstream').write_bytes(u)
k = pathlib.Path('/host/kill'); k.mkdir(exist_ok=True); k.chmod(0o777)  # workers are non-root and must delete the trigger / write .killed (20261128T2032Z crash loop)
(m / '.ready').write_text(json.dumps({'files': FILES, 'rev': REV, 'coordinator_rev': COORD_REV, 'coordinator_sha256': COORD_SHA, 'upstream_coordinator_sha256': U0_SHA}))
print('PREP_OK', flush=True)
''' % (json.dumps(FILES), REV, BUCKET, COORD_SHA, U0_SHA, COORD_REV)


def dep(name, replicas, containers, init=True, labels=None):
    return {'apiVersion': 'apps/v1', 'kind': 'Deployment', 'metadata': {'name': name, 'namespace': NS},
            'spec': {'replicas': replicas, 'selector': {'matchLabels': {'app': name}},
                     'template': {'metadata': {'labels': dict({'app': name}, **(labels or {}))},
                                  'spec': {'tolerations': TOL, 'nodeSelector': POOL, 'terminationGracePeriodSeconds': 5, 'enableServiceLinks': False,
                                           'initContainers': [WAIT_MODEL] if init else [], 'containers': containers, 'volumes': [HOST, MODELVOL]}}}}


def svc(name, port):
    return {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': name, 'namespace': NS},
            'spec': {'selector': {'app': name}, 'ports': [{'port': port, 'targetPort': port}]}}


# Every GPU worker (Dynamo and plain vLLM alike) runs under the same wrapper so two faults are available:
#  delete: Kubernetes API DELETE -> kubelet SIGTERM (forwarded to the server process, as when it was PID 1) -> SIGKILL after grace
#  kill:   driver writes /host/kill/<pod>; the wrapper SIGKILLs the server's whole process group (crash, no drain) and exits 137;
#          the kubelet restarts the container in the same Pod. Kill time is written to /host/kill/<pod>.killed before the kill.
WRAP = r'''rm -f /host/kill/$POD_NAME
python3 -c 'import os,sys; os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])' "$@" & P=$!
trap 'kill -TERM $P 2>/dev/null' TERM
while kill -0 $P 2>/dev/null; do
  if [ -f /host/kill/$POD_NAME ]; then date +%s%N > /host/kill/$POD_NAME.killed; kill -KILL -- -$P; rm -f /host/kill/$POD_NAME; exit 137; fi
  sleep 0.02
done
wait $P'''
PODNAME = {'name': 'POD_NAME', 'valueFrom': {'fieldRef': {'fieldPath': 'metadata.name'}}}


def gpu_container(cmd, env, port=None, probe=None):
    c = {'name': 'w', 'image': IMAGE, 'imagePullPolicy': 'IfNotPresent', 'command': ['bash', '-c', WRAP, 'wrap'] + cmd, 'env': env + [PODNAME],
         'resources': {'requests': {'cpu': '1', 'memory': '6Gi'}, 'limits': {'nvidia.com/gpu': '1', 'memory': '12Gi'}},
         'volumeMounts': [{'name': 'model', 'mountPath': '/model', 'readOnly': True}, {'name': 'host', 'mountPath': '/host'}]}
    if port: c['ports'] = [{'containerPort': port}]
    if probe: c['readinessProbe'] = {'httpGet': {'path': probe, 'port': port}, 'periodSeconds': 1, 'failureThreshold': 3}
    return c


DYNENV = [{'name': 'ETCD_ENDPOINTS', 'value': 'http://etcd:2379'}, {'name': 'NATS_SERVER', 'value': 'nats://nats:4222'},
          {'name': 'DYN_LOG', 'value': 'debug'}, {'name': 'DYN_HEALTH_CHECK_ENABLED', 'value': 'false'}]
items = [
    {'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {'name': NS, 'labels': {'ft-run': RUN.lower()}}},
    {'apiVersion': 'v1', 'kind': 'ServiceAccount', 'metadata': {'name': 'driver', 'namespace': NS}},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'Role', 'metadata': {'name': 'driver', 'namespace': NS},
     'rules': [{'apiGroups': [''], 'resources': ['pods'], 'verbs': ['get', 'list', 'watch', 'create', 'delete']},
               {'apiGroups': [''], 'resources': ['pods/log'], 'verbs': ['get']},
               {'apiGroups': ['apps'], 'resources': ['deployments'], 'verbs': ['get', 'patch']}]},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'ClusterRole', 'metadata': {'name': 'ftllm-driver-nodes'},
     'rules': [{'apiGroups': [''], 'resources': ['nodes'], 'verbs': ['get', 'list']}]},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'ClusterRoleBinding', 'metadata': {'name': 'ftllm-driver-nodes'},
     'roleRef': {'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'ClusterRole', 'name': 'ftllm-driver-nodes'},
     'subjects': [{'kind': 'ServiceAccount', 'name': 'driver', 'namespace': NS}]},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'RoleBinding', 'metadata': {'name': 'driver', 'namespace': NS},
     'roleRef': {'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'Role', 'name': 'driver'}, 'subjects': [{'kind': 'ServiceAccount', 'name': 'driver', 'namespace': NS}]},
    {'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': 'driver', 'namespace': NS},
     'data': {'driver.py': (HERE / 'driver.py').read_text(), 'prompt.json': PROMPT, 'prep.py': PREP}},
    {'apiVersion': 'batch/v1', 'kind': 'Job', 'metadata': {'name': 'prep', 'namespace': NS},
     'spec': {'backoffLimit': 1, 'template': {'spec': {'restartPolicy': 'Never', 'tolerations': TOL, 'nodeSelector': POOL, 'securityContext': ROOT_SC, 'containers': [
         {'name': 'prep', 'image': IMAGE, 'command': ['python3', '/cfg/prep.py'], 'volumeMounts': [{'name': 'host', 'mountPath': '/host'}, {'name': 'cfg', 'mountPath': '/cfg'}]}],
         'volumes': [HOST, {'name': 'cfg', 'configMap': {'name': 'driver'}}]}}}},
    dep('etcd', 1, [{'name': 'etcd', 'image': 'quay.io/coreos/etcd:v3.7.4', 'command': ['etcd', '--data-dir', '/tmp/etcd', '--listen-client-urls', 'http://0.0.0.0:2379',
                     '--advertise-client-urls', 'http://etcd:2379'], 'ports': [{'containerPort': 2379}]}], init=False), svc('etcd', 2379),
    dep('nats', 1, [{'name': 'nats', 'image': 'nats:2.15.3', 'args': ['-js', '-p', '4222'], 'ports': [{'containerPort': 4222}]}], init=False), svc('nats', 4222),
    dep('dynamo-frontend', 1, [{'name': 'f', 'image': IMAGE, 'command': ['python3', '-m', 'dynamo.frontend', '--http-port', '8000', '--router-mode', 'round-robin', '--migration-limit', '3'],
                                'env': DYNENV, 'ports': [{'containerPort': 8000}], 'resources': {'requests': {'cpu': '500m', 'memory': '1Gi'}},
                                # the frontend loads tokenizer/config from the worker-advertised path (/model); without it: 'Model materialization failed' (20261128T1710Z)
                                'volumeMounts': [{'name': 'model', 'mountPath': '/model', 'readOnly': True}]}]),
    svc('dynamo-frontend', 8000),
    dep('dynamo-worker', 2, [gpu_container(['python3', '-m', 'dynamo.vllm'] + VLLM_FLAGS, DYNENV + INV)]),
    dep('ft-a', 0, [gpu_container(['python3', '-m', 'vllm.entrypoints.openai.api_server'] + VLLM_FLAGS + ['--host', '0.0.0.0', '--port', '8000'], INV, 8000, '/health')]), svc('ft-a', 8000),
    dep('ft-b', 0, [gpu_container(['python3', '-m', 'vllm.entrypoints.openai.api_server'] + VLLM_FLAGS + ['--host', '0.0.0.0', '--port', '8000'], INV, 8000, '/health')]), svc('ft-b', 8000),
    {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': 'driver', 'namespace': NS, 'labels': {'app': 'driver'}},
     'spec': {'serviceAccountName': 'driver', 'restartPolicy': 'Never', 'tolerations': TOL, 'nodeSelector': POOL, 'securityContext': ROOT_SC, 'initContainers': [WAIT_MODEL],
              'containers': [{'name': 'driver', 'image': IMAGE, 'command': ['python3', '-u', '/cfg/driver.py'],
                              'env': [{'name': 'RUN', 'value': RUN}, {'name': 'NS', 'value': NS}, {'name': 'DEADLINE_UNIX', 'value': DEADLINE},
                                      {'name': 'IMAGE', 'value': IMAGE}, {'name': 'COORD_SHA', 'value': COORD_SHA}, {'name': 'U0_SHA', 'value': U0_SHA}, {'name': 'VLLM_BATCH_INVARIANT', 'value': '1' if INVARIANT else '0'}, {'name': 'ACCEL', 'value': ACCEL}, {'name': 'FAULTS', 'value': FAULTS}, {'name': 'PHASES', 'value': PHASES}, {'name': 'COORD_REV', 'value': COORD_REV}]
                                     + [{'name': k, 'value': v} for k, v in N.items()],
                              'resources': {'requests': {'cpu': '250m', 'memory': '512Mi'}},
                              'volumeMounts': [{'name': 'host', 'mountPath': '/host'}, {'name': 'cfg', 'mountPath': '/cfg'}]}],
              'volumes': [HOST, {'name': 'cfg', 'configMap': {'name': 'driver'}}]}},
]
print(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': items}, indent=1))
