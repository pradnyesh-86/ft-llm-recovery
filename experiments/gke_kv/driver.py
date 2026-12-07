"""GKE GPU validation of KV restore under Kubernetes.

Why not vLLM: vLLM cannot import our KV checkpoint. The engine here is our reference worker
experiments/aws_k8s/guest/image/service.py (Qwen3-0.6B, torch 2.6.0 cu124 + transformers 4.51.3, DEVICE=cuda) - the same
worker used on AWS (CPU) and Modal (GPU) - now as real Kubernetes Pods on one GKE L4 node (time-shared GPU).

Per trial: fresh source Pod A (WORKER_MODE=source: publishes a KV checkpoint after 4 committed tokens and holds) and fresh
destination Pod B (restore: imports the checkpoint; replay: recomputes the prefix), the ft-llm coordinator (coordinator/build.sh) as
a process in this driver Pod. Fault while A holds 4 tokens:
  delete: Kubernetes API DELETE of Pod A (gracePeriodSeconds 0, UID precondition)
  kill:   SIGKILL of A's server process group via the /host/kill trigger (crash)
Arms: healthy, recompute, restore. Every token stream must equal the same-GPU reference with one finish and one [DONE];
the restore arm must prove the checkpoint import (sha, cached positions, single pending input token).
Single node: all clocks are CLOCK_REALTIME of one VM.
"""
import hashlib, http.client, json, os, pathlib, shutil, ssl, subprocess, sys, time, traceback

RUN = os.environ['RUN']; NS = os.environ['NS']; DEADLINE = float(os.environ['DEADLINE_UNIX'])
IMAGE = os.environ['IMAGE']; COORD_SHA = os.environ['COORD_SHA']
N = int(os.environ.get('N', '10')); N_OVERHEAD = int(os.environ.get('N_OVERHEAD', '20'))
FAULTS = os.environ.get('FAULTS', 'delete,kill').split(',')
# destination warmth per fault trial: 'cold' (fresh process, first CUDA forward on the recovery path) and/or 'warm'
# (WARMUP_FORWARD=1: 16-token prefill + 1 decode on a throwaway DynamicCache before readiness; same option as Modal --warm)
DEST = os.environ.get('DEST', 'cold').split(',')
SPECS = os.environ.get('SPECS', 'client-reference.json,prompts/long512.json').split(',')
H = pathlib.Path('/host'); KILLDIR = H / 'kill'
TOKEN = pathlib.Path('/var/run/secrets/kubernetes.io/serviceaccount/token').read_text()
CTX = ssl.create_default_context(cafile='/var/run/secrets/kubernetes.io/serviceaccount/ca.crt')
TOL = [{'key': 'nvidia.com/gpu', 'operator': 'Exists', 'effect': 'NoSchedule'}]
POOL = {'cloud.google.com/gke-nodepool': 'gpu'}
HOSTVOL = {'name': 'host', 'hostPath': {'path': '/var/lib/ftllm', 'type': 'Directory'}}
# same wrapper as experiments/gke_compare/render.py (delete -> SIGTERM forwarded to the server; kill -> SIGKILL of the group)
WRAP = r'''rm -f /host/kill/$POD_NAME
python3 -c 'import os,sys; os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])' "$@" & P=$!
trap 'kill -TERM $P 2>/dev/null' TERM
while kill -0 $P 2>/dev/null; do
  if [ -f /host/kill/$POD_NAME ]; then date +%s%N > /host/kill/$POD_NAME.killed; kill -KILL -- -$P; rm -f /host/kill/$POD_NAME; exit 137; fi
  sleep 0.02
done
wait $P'''


def need(ok, why):
    if not ok: raise RuntimeError(why)


def sha(p): return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()


def time_left(): return DEADLINE - time.time()


def k8s(method, path, body=None, raw=False):
    c = http.client.HTTPSConnection('kubernetes.default.svc', 443, context=CTX, timeout=15)
    try:
        c.request(method, path, json.dumps(body) if body is not None else None, {'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/json'})
        r = c.getresponse(); b = r.read()
        if raw: return r.status, b
        need(r.status < 300, '%s %s -> %s %s' % (method, path, r.status, b[:300])); return json.loads(b)
    finally: c.close()


def pod_get(name): return k8s('GET', '/api/v1/namespaces/%s/pods/%s' % (NS, name))


def pod_ready(p):
    return p['status'].get('phase') == 'Running' and any(c['type'] == 'Ready' and c['status'] == 'True' for c in p['status'].get('conditions', []))


def pod_drop(name, t=90):
    """Non-designated cleanup (trial teardown)."""
    k8s('DELETE', '/api/v1/namespaces/%s/pods/%s' % (NS, name), {'gracePeriodSeconds': 0}, raw=True)
    end = time.time() + t
    while time.time() < end and k8s('GET', '/api/v1/namespaces/%s/pods/%s' % (NS, name), raw=True)[0] == 200: time.sleep(0.3)


# ------------------------------------------------------------------------------------------------ parent: one child per prompt
def main():
    print('driver start', RUN, 'specs', SPECS, 'faults', FAULTS, 'n', N, flush=True)
    for spec in SPECS:
        if time_left() < 900: print('skip spec (deadline)', spec, flush=True); continue
        rc = subprocess.run([sys.executable, '-u', __file__, 'child', spec]).returncode
        print('child', spec, 'rc', rc, flush=True)
    print('DRIVER_DONE', flush=True)
    time.sleep(10 ** 6)  # keep the Pod for `kubectl exec ... tar` collection


# ------------------------------------------------------------------------------------------------ child: one prompt spec
def child(spec):
    label = 'short' if spec == 'client-reference.json' else pathlib.Path(spec).stem
    OUT = H / 'results' / RUN / label; OUT.mkdir(parents=True, exist_ok=False)
    TR = H / 'trials' / RUN / label; TR.mkdir(parents=True)
    CK = H / 'ck' / RUN / label; CK.mkdir(parents=True)
    G = pathlib.Path('/tmp/guest-' + label); shutil.copytree(H / 'guest', G)
    if spec != 'client-reference.json':
        need(spec.startswith('prompts/long') and spec.endswith('.json'), 'bad spec'); shutil.copy(G / spec, G / 'client-reference.json')
    sys.path.insert(0, str(G))
    import client, overhead, trials
    from kvprotect.real_recovery_smoke import observe_stream, HTTPTransport
    from kvprotect.recovery_acceptance import verify_audit
    SPEC, PROMPT = client.SPEC, client.PROMPT
    shutil.copy(H / 'bin/coordinator', '/tmp/coordinator'); os.chmod('/tmp/coordinator', 0o755)
    need(sha('/tmp/coordinator') == COORD_SHA, 'coordinator artifact mismatch')
    names = set()

    def record(name, data):
        need(name not in names, 'duplicate record ' + name); names.add(name)
        (OUT / (name + '.json')).write_text(json.dumps(data, default=str) + '\n'); print('REC', label, name, json.dumps(data, default=str)[:240], flush=True)

    node = k8s('GET', '/api/v1/nodes?labelSelector=cloud.google.com%2Fgke-nodepool%3Dgpu')['items']
    record('environment', {'run': RUN, 'spec': spec, 'prompt_tokens': len(PROMPT), 'image': IMAGE, 'coordinator_sha256': COORD_SHA,
                           'coordinator_rev': os.environ.get('COORD_REV'), 'service_py_sha256': sha(G / 'image/service.py'),
                           'client_reference_sha256': sha(G / 'client-reference.json'), 'model_safetensors_sha256': sha(H / 'model/model.safetensors'),
                           'py_freeze': (H / 'py-freeze.txt').read_text() if (H / 'py-freeze.txt').exists() else None, 'prep': json.loads((H / 'model/.ready').read_text()),
                           'faults': FAULTS, 'dest': DEST, 'n': N, 'n_overhead': N_OVERHEAD,
                           'node': [{'name': x['metadata']['name'], 'labels': {k: v for k, v in x['metadata']['labels'].items() if 'gke' in k or 'nvidia' in k or 'instance-type' in k},
                                     'kubelet': x['status']['nodeInfo']['kubeletVersion'], 'os': x['status']['nodeInfo']['osImage']} for x in node]})
    seq = [0]

    def worker(tag, role, run_id, mode, ordinal=1, source_uid=None, warm=False):
        seq[0] += 1; name = ('%s-%s-%s' % (label, role, tag)).lower().replace('_', '-')[:63]
        d = TR / name; d.mkdir()
        env = {'RUN_ID': run_id, 'WORKER_MODE': mode, 'SOURCE_ORDINAL': str(ordinal), 'CHECKPOINT_DIR': str(CK), 'MODEL_DIR': '/host/model', 'PORT': '8000',
               'DEVICE': 'cuda', 'TORCH_THREADS': '2', 'DESIGNATED_PROMPT_IDS': json.dumps(PROMPT), 'WARMUP_FORWARD': '1' if warm else '0', 'PYTHONPATH': '/host/py',
               'HF_HUB_OFFLINE': '1', 'TRANSFORMERS_OFFLINE': '1', 'TOKENIZERS_PARALLELISM': 'false', 'PYTHONUNBUFFERED': '1'}
        if source_uid: env['SOURCE_POD_UID'] = source_uid
        envl = [{'name': k, 'value': v} for k, v in env.items()] + [{'name': k, 'valueFrom': {'fieldRef': {'fieldPath': f}}} for k, f in
                                                                     (('POD_UID', 'metadata.uid'), ('HOST', 'status.podIP'), ('POD_NAME', 'metadata.name'))]
        cmd = ['bash', '-c', WRAP, 'wrap', 'bash', '-c', 'exec python3 -Bu /host/guest/image/service.py > %s/events 2>&1' % d]
        pod = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'labels': {'app': 'kvw', 'ft-role': role}},
               'spec': {'restartPolicy': 'Never', 'terminationGracePeriodSeconds': 1, 'enableServiceLinks': False, 'automountServiceAccountToken': False,
                        'tolerations': TOL, 'nodeSelector': POOL, 'securityContext': {'runAsUser': 0},
                        'containers': [{'name': 'w', 'image': IMAGE, 'imagePullPolicy': 'IfNotPresent', 'command': cmd, 'env': envl,
                                        'resources': {'requests': {'cpu': '1', 'memory': '4Gi'}, 'limits': {'nvidia.com/gpu': '1', 'memory': '12Gi'}},
                                        'readinessProbe': {'httpGet': {'path': '/health', 'port': 8000}, 'periodSeconds': 1, 'timeoutSeconds': 1},
                                        'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}], 'volumes': [HOSTVOL]}}
        p = k8s('POST', '/api/v1/namespaces/%s/pods' % NS, pod)
        return {'name': name, 'uid': p['metadata']['uid'], 'dir': d, 'role': role}

    def wait_workers(*ws, t=300):
        end = time.time() + t
        for w in ws:
            while True:
                p = pod_get(w['name']); need(p['metadata']['uid'] == w['uid'], 'pod replaced')
                need(p['status'].get('phase') not in ('Failed', 'Succeeded'), 'worker %s exited: %s %s' % (w['name'], p['status'].get('phase'), (w['dir'] / 'events').read_text()[-600:] if (w['dir'] / 'events').exists() else ''))
                if pod_ready(p): w['ip'] = p['status']['podIP']; w['pod'] = p; break
                need(time.time() < end, 'worker readiness timeout ' + w['name']); time.sleep(0.5)
        return ws

    def stop(*ws):
        for w in ws: k8s('DELETE', '/api/v1/namespaces/%s/pods/%s' % (NS, w['name']), {'gracePeriodSeconds': 0}, raw=True)
        for w in ws: pod_drop(w['name'])

    port = [8080]

    def coordinator(tag, a, b, audit=True):
        d = TR / ('coord-' + tag); d.mkdir(); args = []
        for k, w in (('a', a), ('b', b)):
            f = d / (k + '.json'); f.write_text(json.dumps(pod_get(w['name']))); args += ['--' + k + '-pod', str(f), '--' + k + '-name', w['name'], '--' + k + '-uid', w['uid']]
        port[0] += 1
        subprocess.run([sys.executable, '-B', str(G / 'render.py'), '--out', str(d / 'cfg'), '--namespace', NS, '--listen-ip', '127.0.0.1', '--listen-port', str(port[0])] + args,
                       check=True, timeout=10, capture_output=True)
        cmd = ['/tmp/coordinator', '--config', str(d / 'cfg/coordinator.json'), '--experimental-recompute-workers', str(d / 'cfg/workers.json')]
        auditf = None
        if audit: (d / 'audit').mkdir(); auditf = d / 'audit/events'; cmd += ['--experimental-recompute-audit', str(auditf)]
        cmd += ['--secure-serving=false', '--metrics-port=0', '--tracing=false']
        log = open(d / 'stderr.log', 'w'); p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        end = time.time() + 60
        while True:
            try:
                c = http.client.HTTPConnection('127.0.0.1', port[0], timeout=1); c.request('GET', '/readyz')
                if c.getresponse().status == 200: break
            except Exception: pass
            need(p.poll() is None and time.time() < end, 'coordinator not ready'); time.sleep(0.2)
        return 'http://127.0.0.1:%d' % port[0], auditf, p

    def status(w):
        c = http.client.HTTPConnection(w['ip'], 8000, timeout=1); c.request('GET', '/__ftllm__/status'); return json.loads(c.getresponse().read())

    rows = trials.rows

    def events(w): return rows(w['dir'] / 'events')

    # -- calibration + healthy-path overhead (A healthy, B idle healthy so the coordinator has two distinct workers)
    a = worker('ovh', 'decode-a', 'gke-%s-overhead' % label, 'healthy'); b = worker('ovh', 'decode-b', 'gke-%s-overhead-b' % label, 'healthy')
    wait_workers(a, b, t=600)  # first start includes the image pull
    url, audit, cp = coordinator('overhead', a, b); url_na, _, cp2 = coordinator('overhead-noaudit', a, b, audit=False)
    origins = {'direct': 'http://%s:8000' % a['ip'], 'coordinator': url, 'coordinator_noaudit': url_na}
    rs = {p: overhead.stream_once(p, origins[p], SPEC) for p in ('direct', 'coordinator')}
    d_ids, c_ids = rs['direct']['token_ids'], rs['coordinator']['token_ids']
    loaded = trials.ones(events(a), 'loaded')
    record('reference-calibration', {'pass': d_ids == c_ids and len(d_ids) == 20, 'ids': d_ids, 'coordinator_ids': c_ids, 'sha256': client.reference_digest(d_ids),
                                     'pinned_reference_ids': client.PINNED_REF, 'matches_pinned_cpu_reference': d_ids == client.PINNED_REF, 'platform': 'gke L4 cuda', 'worker_loaded': loaded})
    need(d_ids == c_ids and len(d_ids) == 20 and loaded['device'] == 'cuda', 'GPU calibration direct != coordinator (or not on cuda)')
    client.set_reference(d_ids); REF = client.REF
    res = overhead.run_stage(origins, lambda p, o: overhead.stream_once(p, o, SPEC), REF, n=N_OVERHEAD)
    record('healthy-path-observation', {'n_per_path': N_OVERHEAD, 'rows': res['rows'], 'warmup': res['warmup'], 'paths': list(overhead.PATHS)})
    for x in (cp, cp2): x.kill(); x.wait(10)
    stop(a, b)

    # -- trials
    def fault(mode, a):
        if mode == 'delete':
            t = time.time_ns()
            st, bd = k8s('DELETE', '/api/v1/namespaces/%s/pods/%s' % (NS, a['name']),
                         {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'gracePeriodSeconds': 0, 'preconditions': {'uid': a['uid']}}, raw=True)
            need(st in (200, 202), 'fault DELETE rejected %s %s' % (st, bd[:200])); return t
        need(mode == 'kill', 'fault mode'); (KILLDIR / (a['name'] + '.killed')).unlink(missing_ok=True)
        t = time.time_ns(); (KILLDIR / a['name']).write_text(str(t)); return t

    def barrier_for(mode, a, sent):
        def barrier(ids):
            need(ids == REF[:4], 'wrong prefix'); st = status(a)
            need(st['phase'] == 'holding_four' and st['pod_uid'] == a['uid'], 'source not holding: %s' % st)
            sent.append(fault(mode, a))
        return barrier

    plan = [('healthy', None, None, i) for i in range(N)] + [(arm, mode, dw, i) for mode in FAULTS for i in range(N) for dw in DEST for arm in ('recompute', 'restore')]
    trial_rows = []
    for arm, mode, dw, i in plan:
        if time_left() < 240: record('stopped-at-deadline', {'trials_done': len(trial_rows), 'planned': len(plan)}); break
        tag = '%s-%02d' % (arm, i) if arm == 'healthy' else ('%s-%s-%02d' % (arm, mode, i) if DEST == ['cold'] else '%s-%s-%s-%02d' % (arm, mode, dw, i)); run_id = 'gke-%s-%s' % (label, tag)
        row = {'arm': arm, 'fault': mode, 'dest': dw, 'i': i, 'pass': False}; a = b = cpp = auditf = None; sent = []
        try:
            a = worker(tag, 'decode-a', run_id, 'healthy' if arm == 'healthy' else 'source')
            b = worker(tag, 'decode-b', run_id, 'restore' if arm == 'restore' else 'replay', source_uid=a['uid'], warm=dw == 'warm')
            wait_workers(a, b)
            url, auditf, cpp = coordinator(tag, a, b)
            body = {'model': SPEC['model'], 'prompt': PROMPT, 'max_tokens': 20, 'temperature': 0, 'n': 1, 'stream': True}
            t0 = time.time_ns()
            with HTTPTransport().stream(url, body, 120) as resp:
                wire = observe_stream(resp, PROMPT, 20, None if arm == 'healthy' else barrier_for(mode, a, sent))
            end = time.monotonic() + 3
            while time.monotonic() < end and not any(r['event'] == 'final' for r in rows(auditf)): time.sleep(0.02)
            rs_ = rows(auditf); src, dest = events(a), events(b)
            row.update(match=wire['token_ids'] == REF, finish=wire['finish_count'], done=wire['done_count'], tokens=len(wire['token_ids']),
                       ttft_s=(wire['token_unix_ns'][0] - t0) / 1e9, e2e_s=(wire['done_unix_ns'] - t0) / 1e9)
            need(row['match'] and row['finish'] == 1 and row['done'] == 1, 'stream/reference')
            if arm == 'healthy':
                trials.healthy_audit(rs_, wire, a); need(len(dest) == 1 and trials.ones(src, 'loaded')['device'] == 'cuda', 'healthy worker')
            else:
                need(len(sent) == 1, 'fault not injected'); v = verify_audit(auditf, wire, PROMPT, 20, a['uid'], b['uid'])
                trials.validate_fault(v, rs_, sent[0]); obs = trials.recovery_observation(rs_, a, b, sent[0])
                man = json.loads((CK / run_id / 'manifest.json').read_text())
                ff = trials.ones(dest, 'first_forward'); ld = trials.ones(dest, 'loaded'); need(ld['device'] == 'cuda', 'device')
                need(('warmup_s' in ld) == (dw == 'warm'), 'destination warmth not as planned'); row['dest_warmup_s'] = ld.get('warmup_s')
                if arm == 'restore':
                    imp = trials.ones(dest, 'checkpoint_imported'); nn = len(PROMPT) + 3
                    need(imp['checkpoint_sha256'] == man['checkpoint_sha256'] and imp['source_pod_uid'] == a['uid'] and ff['cached_before'] == nn and ff['input_ids'] == REF[3:4],
                         'KV import not proven')
                else:
                    rb = trials.ones(dest, 'prefix_recomputed'); need(rb['checkpoint_read'] is False and ff['cached_before'] == 0 and ff['input_ids'] == PROMPT, 'replay not proven')
                killed = None
                if mode == 'kill':
                    kf = KILLDIR / (a['name'] + '.killed'); e2 = time.time() + 10
                    while time.time() < e2 and not kf.exists(): time.sleep(0.05)
                    killed = int(kf.read_text().strip()) if kf.exists() else None
                row.update(fault_sent_unix_ns=sent[0], killed_unix_ns=killed, rto_server_s=(obs['first_replacement_unix_ns'] - sent[0]) / 1e9,
                           rto_client_s=(wire['token_unix_ns'][4] - sent[0]) / 1e9, detection_s=(obs['attempt_failed_unix_ns'] - sent[0]) / 1e9,
                           epoch_from=obs['epoch_from'], epoch_to=obs['epoch_to'], attempt_failed_reason=obs['attempt_failed_reason'], kv=trials.kv_cost(arm, src, dest, man))
            row['pass'] = True
        except Exception as e:
            row['error'] = '%s: %s' % (type(e).__name__, str(e)[:300]); row['traceback'] = traceback.format_exc()[-1500:]
        finally:
            if cpp: cpp.kill(); cpp.wait(10)
            rec = {'row': row}
            for k, w in (('worker_a_events', a), ('worker_b_events', b)):
                if w:
                    try: rec[k] = events(w)
                    except Exception as e: rec[k] = 'unreadable: %s' % e
            rec['audit'] = rows(auditf) if auditf else []
            record('trial-' + tag, rec)
            stop(*[w for w in (a, b) if w])
        trial_rows.append(row)
        print('TRIAL', label, tag, 'pass', row['pass'], row.get('rto_client_s'), row.get('error', ''), flush=True)
    record('trial-rows', trial_rows)


if __name__ == '__main__':
    if len(sys.argv) > 2 and sys.argv[1] == 'child': child(sys.argv[2])
    else: main()
