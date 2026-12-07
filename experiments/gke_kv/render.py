"""Render the GKE KV-restore manifests (JSON List). Usage: render.py RUN BUCKET DEADLINE_UNIX GUEST_SHA256 > manifests.json

Image: official PyTorch 2.6.0 CUDA 12.4 runtime (digest-pinned) + transformers 4.51.3 / safetensors 0.8.0 installed by the prep
Job into the node's hostPath (/var/lib/ftllm/py) - the exact versions service.py enforces (same stack as the Modal GPU runs).
"""
import json, os, pathlib, re, sys

HERE = pathlib.Path(__file__).resolve().parent; ROOT = HERE.parents[1]
RUN, BUCKET, DEADLINE, GUEST_SHA = sys.argv[1:5]
NS = 'ftllm'
IMAGE = 'docker.io/pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime@sha256:77f17f843507062875ce8be2a6f76aa6aa3df7f9ef1e31d9d7432f4b0f563dee'
COORD_REV = os.environ['COORD_REV']; COORD_SHA = os.environ['COORD_SHA']
SRC = (ROOT / 'experiments/aws_k8s/guest/image/service.py').read_text()
REV = re.search(r"^REV = '([0-9a-f]{40})'", SRC, re.M).group(1)
FILES = eval(re.search(r'^FILES = (\{.*\})', SRC, re.M).group(1))
TOL = [{'key': 'nvidia.com/gpu', 'operator': 'Exists', 'effect': 'NoSchedule'}]
POOL = {'cloud.google.com/gke-nodepool': 'gpu'}
HOST = {'name': 'host', 'hostPath': {'path': '/var/lib/ftllm', 'type': 'DirectoryOrCreate'}}
ROOT_SC = {'runAsUser': 0, 'runAsGroup': 0}
PINS = ['transformers==4.51.3', 'safetensors==0.8.0']

PREP = r'''
import hashlib, io, json, pathlib, subprocess, sys, tarfile, urllib.request
FILES = %s; REV = %r; BUCKET = %r; COORD_SHA = %r; COORD_REV = %r; GUEST_SHA = %r; PINS = %r
h = pathlib.Path('/host')
subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--no-cache-dir', '--disable-pip-version-check', '--target', '/host/py'] + PINS)
(h / 'py-freeze.txt').write_text(subprocess.check_output([sys.executable, '-m', 'pip', 'list', '--format=freeze', '--path', '/host/py'], text=True))
sys.path.insert(0, '/host/py')
import torch, transformers, safetensors
assert torch.__version__.split('+')[0] == '2.6.0' and transformers.__version__ == '4.51.3' and safetensors.__version__ == '0.8.0', (torch.__version__, transformers.__version__)
from huggingface_hub import snapshot_download
m = h / 'model'; m.mkdir(parents=True, exist_ok=True)
snapshot_download('Qwen/Qwen3-0.6B', revision=REV, local_dir=str(m), allow_patterns=list(FILES))
sha = lambda b: hashlib.sha256(b).hexdigest()
bad = {f: sha((m / f).read_bytes()) for f in FILES if sha((m / f).read_bytes()) != FILES[f]}
assert not bad, 'model sha mismatch %%s' %% bad
tok = json.load(urllib.request.urlopen(urllib.request.Request('http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token', headers={'Metadata-Flavor': 'Google'})))['access_token']
get = lambda o: urllib.request.urlopen(urllib.request.Request('https://storage.googleapis.com/storage/v1/b/%%s/o/%%s?alt=media' %% (BUCKET, o), headers={'Authorization': 'Bearer ' + tok})).read()
b = get('coordinator-' + COORD_REV); assert sha(b) == COORD_SHA, 'coordinator sha mismatch'
d = h / 'bin'; d.mkdir(exist_ok=True); (d / 'coordinator').write_bytes(b)
g = get('guest.tar'); assert sha(g) == GUEST_SHA, 'guest tar sha mismatch'
gd = h / 'guest'; gd.mkdir(exist_ok=True)
with tarfile.open(fileobj=io.BytesIO(g)) as t:
    for mem in t.getmembers():
        assert not mem.name.startswith('/') and '..' not in mem.name.split('/'), mem.name
    t.extractall(gd)
for x in ('kill', 'ck', 'trials', 'results'): (h / x).mkdir(exist_ok=True); (h / x).chmod(0o777)
(m / '.ready').write_text(json.dumps({'files': FILES, 'rev': REV, 'coordinator_rev': COORD_REV, 'coordinator_sha256': COORD_SHA, 'guest_tar_sha256': GUEST_SHA,
                                      'torch': torch.__version__, 'transformers': transformers.__version__, 'safetensors': safetensors.__version__, 'python': sys.version.split()[0]}))
print('PREP_OK', flush=True)
''' % (json.dumps(FILES), REV, BUCKET, COORD_SHA, COORD_REV, GUEST_SHA, PINS)

WAIT = {'name': 'wait-prep', 'image': IMAGE, 'command': ['bash', '-c', 'until [ -f /host/model/.ready ]; do sleep 2; done'], 'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}
env = {'RUN': RUN, 'NS': NS, 'DEADLINE_UNIX': DEADLINE, 'IMAGE': IMAGE, 'COORD_SHA': COORD_SHA, 'COORD_REV': COORD_REV, 'PYTHONPATH': '/host/py',
       'N': os.environ.get('N', '10'), 'N_OVERHEAD': os.environ.get('N_OVERHEAD', '20'), 'FAULTS': os.environ.get('FAULTS', 'delete,kill'), 'DEST': os.environ.get('DEST', 'cold'),
       'SPECS': os.environ.get('SPECS', 'client-reference.json,prompts/long512.json')}
items = [
    {'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {'name': NS, 'labels': {'ft-run': RUN.lower()}}},
    {'apiVersion': 'v1', 'kind': 'ServiceAccount', 'metadata': {'name': 'driver', 'namespace': NS}},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'Role', 'metadata': {'name': 'driver', 'namespace': NS},
     'rules': [{'apiGroups': [''], 'resources': ['pods'], 'verbs': ['get', 'list', 'watch', 'create', 'delete']}, {'apiGroups': [''], 'resources': ['pods/log'], 'verbs': ['get']}]},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'RoleBinding', 'metadata': {'name': 'driver', 'namespace': NS},
     'roleRef': {'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'Role', 'name': 'driver'}, 'subjects': [{'kind': 'ServiceAccount', 'name': 'driver', 'namespace': NS}]},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'ClusterRole', 'metadata': {'name': 'ftllm-driver-nodes'}, 'rules': [{'apiGroups': [''], 'resources': ['nodes'], 'verbs': ['get', 'list']}]},
    {'apiVersion': 'rbac.authorization.k8s.io/v1', 'kind': 'ClusterRoleBinding', 'metadata': {'name': 'ftllm-driver-nodes'},
     'roleRef': {'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'ClusterRole', 'name': 'ftllm-driver-nodes'}, 'subjects': [{'kind': 'ServiceAccount', 'name': 'driver', 'namespace': NS}]},
    {'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': 'driver', 'namespace': NS}, 'data': {'driver.py': (HERE / 'driver.py').read_text(), 'prep.py': PREP}},
    {'apiVersion': 'batch/v1', 'kind': 'Job', 'metadata': {'name': 'prep', 'namespace': NS},
     'spec': {'backoffLimit': 1, 'template': {'spec': {'restartPolicy': 'Never', 'tolerations': TOL, 'nodeSelector': POOL, 'securityContext': ROOT_SC, 'containers': [
         {'name': 'prep', 'image': IMAGE, 'command': ['python3', '/cfg/prep.py'], 'volumeMounts': [{'name': 'host', 'mountPath': '/host'}, {'name': 'cfg', 'mountPath': '/cfg'}]}],
         'volumes': [HOST, {'name': 'cfg', 'configMap': {'name': 'driver'}}]}}}},
    {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': 'driver', 'namespace': NS, 'labels': {'app': 'driver'}},
     'spec': {'serviceAccountName': 'driver', 'restartPolicy': 'Never', 'tolerations': TOL, 'nodeSelector': POOL, 'securityContext': ROOT_SC, 'initContainers': [WAIT],
              'containers': [{'name': 'driver', 'image': IMAGE, 'command': ['python3', '-u', '/cfg/driver.py'], 'env': [{'name': k, 'value': v} for k, v in env.items()],
                              'resources': {'requests': {'cpu': '1', 'memory': '2Gi'}},
                              'volumeMounts': [{'name': 'host', 'mountPath': '/host'}, {'name': 'cfg', 'mountPath': '/cfg'}]}],
              'volumes': [HOST, {'name': 'cfg', 'configMap': {'name': 'driver'}}]}},
]
print(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': items}, indent=1))
