"""In-cluster driver: Dynamo request migration vs ft-llm coordinator (recompute) vs U0 stock llm-d + client retry vs C0
client retry, on the SAME vLLM build (nvcr.io/nvidia/ai-dynamo/vllm-runtime:1.7.0) on GKE. Two faults per system (FAULTS):
  delete = Kubernetes API DELETE of the serving worker Pod (gracePeriodSeconds=0, UID precondition); ReplicaSet replaces it
  kill   = SIGKILL of the serving worker's whole process group (crash, no SIGTERM drain); kubelet restarts the container
Python stdlib only.

Records JSON per item into /host/results/<RUN>/. Oracle: full streamed text must equal an uninterrupted run (vLLM
batch-invariant mode); every reference variant is kept; stream contract (1 finish, 1 [DONE], no error) separately.
RTO = DELETE sent -> end of the largest post-delete inter-chunk gap (client-visible stall).
"""
import http.client, json, os, pathlib, ssl, sys, time, traceback, urllib.request

RUN = os.environ['RUN']; NS = os.environ['NS']; DEADLINE = float(os.environ['DEADLINE_UNIX'])
N = {'dynamo': int(os.environ.get('N_DYNAMO', '10')), 'ftllm': int(os.environ.get('N_FTLLM', '10')), 'u0': int(os.environ.get('N_U0', '10')), 'c0': int(os.environ.get('N_C0', '5'))}
FAULTS = os.environ.get('FAULTS', 'delete').split(',')
PHASES = os.environ.get('PHASES', 'dynamo,ftllm,u0,c0').split(',')
MAX_TOKENS = int(os.environ.get('MAX_TOKENS', '128')); KILL_AFTER = int(os.environ.get('KILL_AFTER', '4'))
SPEC = json.loads(pathlib.Path('/cfg/prompt.json').read_text()); PROMPT = SPEC['prompt_ids']
OUT = pathlib.Path('/host/results') / RUN; OUT.mkdir(parents=True, exist_ok=True)
MODEL = 'Qwen/Qwen3-0.6B'
TOKEN = pathlib.Path('/var/run/secrets/kubernetes.io/serviceaccount/token').read_text()
CTX = ssl.create_default_context(cafile='/var/run/secrets/kubernetes.io/serviceaccount/ca.crt')


def record(name, data):
    (OUT / (name + '.json')).write_text(json.dumps(data, default=str) + '\n'); print('REC', name, json.dumps(data, default=str)[:300], flush=True)


def need(ok, why):
    if not ok: raise RuntimeError(why)


def k8s(method, path, body=None, raw=False):
    c = http.client.HTTPSConnection('kubernetes.default.svc', 443, context=CTX, timeout=15)
    try:
        c.request(method, path, json.dumps(body) if body is not None else None,
                  {'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/strategic-merge-patch+json' if method == 'PATCH' else 'application/json'})
        r = c.getresponse(); b = r.read()
        if raw: return r.status, b
        need(r.status < 300, '%s %s -> %s %s' % (method, path, r.status, b[:300])); return json.loads(b)
    finally: c.close()


def pods(app):
    items = k8s('GET', '/api/v1/namespaces/%s/pods?labelSelector=app%%3D%s' % (NS, app))['items']
    return [p for p in items if not p['metadata'].get('deletionTimestamp')]


def ready(p):
    return p['status'].get('phase') == 'Running' and any(c['type'] == 'Ready' and c['status'] == 'True' for c in p['status'].get('conditions', []))


def wait_ready(app, count, t=900):
    end = time.time() + t
    while time.time() < end:
        ps = [p for p in pods(app) if ready(p)]
        if len(ps) >= count: return ps
        time.sleep(1)
    raise RuntimeError('timeout: %d ready pods of %s' % (count, app))


def delete_pod(p):
    """Designated fault. Returns the unix ns at which the DELETE was sent."""
    m = p['metadata']; t = time.time_ns()
    st, b = k8s('DELETE', '/api/v1/namespaces/%s/pods/%s' % (NS, m['name']),
                {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'gracePeriodSeconds': 0, 'preconditions': {'uid': m['uid']}}, raw=True)
    need(st in (200, 202), 'fault DELETE rejected %s %s' % (st, b[:200])); return t


KILLDIR = pathlib.Path('/host/kill')


def restarts(p):
    return sum(c.get('restartCount', 0) for c in p['status'].get('containerStatuses', []))


def fault(p, mode):
    """Designated fault on Pod p. Returns (unix ns the fault was issued, info dict)."""
    if mode == 'delete': return delete_pod(p), {'mode': 'delete'}
    need(mode == 'kill', 'unknown fault mode ' + mode)
    name = p['metadata']['name']; (KILLDIR / (name + '.killed')).unlink(missing_ok=True); t = time.time_ns(); (KILLDIR / name).write_text(str(t))
    return t, {'mode': 'kill', 'restarts_before': restarts(p), 'pod': name}


def fault_done(p, mode, info, t=180):
    """After the trial: kill time as executed by the wrapper; for kill wait until the container restarted."""
    if mode != 'kill': return info
    f = KILLDIR / (info['pod'] + '.killed'); end = time.time() + t
    while time.time() < end and not f.exists(): time.sleep(0.05)
    info['killed_unix_ns'] = int(f.read_text().strip()) if f.exists() else None
    f.unlink(missing_ok=True)
    while time.time() < end:
        q = k8s('GET', '/api/v1/namespaces/%s/pods/%s' % (NS, info['pod']))
        if restarts(q) > info['restarts_before']: info['restarted'] = True; return info
        time.sleep(0.5)
    info['restarted'] = False; return info


def scale(name, n):
    k8s('PATCH', '/apis/apps/v1/namespaces/%s/deployments/%s' % (NS, name), {'spec': {'replicas': n}})


def pod_log(p):
    st, b = k8s('GET', '/api/v1/namespaces/%s/pods/%s/log' % (NS, p['metadata']['name']), raw=True)
    return b if st == 200 else b''


def get(url, t=3):
    with urllib.request.urlopen(url, timeout=t) as r: return r.read()


def wait_url(url, t=900, pred=lambda b: True):
    end = time.time() + t
    while time.time() < end:
        try:
            b = get(url)
            if pred(b): return b
        except Exception: pass
        time.sleep(1)
    raise RuntimeError('timeout waiting for ' + url)


def stream(host, port, body, on_chunk=None, timeout=120):
    out = {'chunks': [], 'finish': [], 'done': 0, 'error': None, 'start_ns': time.time_ns(), 'status': None}
    c = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        c.request('POST', '/v1/completions', json.dumps(body), {'Content-Type': 'application/json'}); r = c.getresponse(); out['status'] = r.status
        if r.status != 200: out['error'] = r.read(2000).decode(errors='replace'); return out
        while True:
            line = r.readline()
            if not line: break
            line = line.strip()
            if not line.startswith(b'data:'): continue
            data = line[5:].strip()
            if data == b'[DONE]': out['done'] += 1; continue
            try: v = json.loads(data)
            except Exception: out['error'] = 'bad frame: ' + data[:200].decode(errors='replace'); break
            if 'error' in v: out['error'] = json.dumps(v)[:500]; continue
            for ch in v.get('choices', []):
                txt = ch.get('text') or ''; ids = ch.get('token_ids')
                if txt or ids: out['chunks'].append((time.time_ns(), txt, ids))
                if ch.get('finish_reason'): out['finish'].append(ch['finish_reason'])
            if on_chunk: on_chunk(len(out['chunks']))
    except Exception as e:
        out['error'] = '%s: %s' % (type(e).__name__, str(e)[:300])
    finally: c.close()
    out['end_ns'] = time.time_ns(); return out


def text(o): return ''.join(t for _, t, _ in o['chunks'])


def summarise(o, ref_text, variants, kill_ns, at_kill):
    t = text(o); ts = [x for x, _, _ in o['chunks']]
    post = [k for k, x in enumerate(ts) if x > kill_ns]
    gaps = [(ts[k] - (ts[k - 1] if k > 0 and ts[k - 1] > kill_ns else kill_ns), k) for k in post]
    gmax, kres = max(gaps) if gaps else (None, None)
    stall_start = (ts[kres - 1] if kres and ts[kres - 1] > kill_ns else kill_ns) if gaps else None
    div = next((k for k, (a, b) in enumerate(zip(t, ref_text)) if a != b), None if len(t) == len(ref_text) else min(len(t), len(ref_text)))
    clean = o['done'] == 1 and len(o['finish']) == 1 and o['error'] is None
    return {'exact': t == ref_text and clean, 'matches_any_reference': t in variants and clean, 'contract': clean, 'first_char_divergence': div,
            'chars': len(t), 'ref_chars': len(ref_text), 'chunks': len(ts), 'finish': o['finish'], 'done': o['done'], 'status': o['status'], 'error': o['error'],
            'chunks_at_kill': at_kill, 'rto_s': (gmax / 1e9) if gmax is not None else None, 'first_post_kill_chunk_s': ((ts[post[0]] - kill_ns) / 1e9) if post else None,
            'stall_start_after_fault_s': ((stall_start - kill_ns) / 1e9) if gaps else None, 'fault_to_resume_s': ((ts[kres] - kill_ns) / 1e9) if gaps else None,
            'chunks_after_fault_before_stall': sum(1 for k in post if k < kres) if gaps else None,
            'text': t, 'chunk_unix_ns': ts}


def references(system, targets, body):
    refs = [stream(h, p, body) for h, p in targets]
    for k, r in enumerate(refs): need(r['error'] is None and r['done'] == 1 and len(r['finish']) == 1, '%s reference %d failed: %s' % (system, k, r['error']))
    texts = [text(r) for r in refs]; variants = sorted(set(texts), key=texts.index)
    record(system + '-reference', {'deterministic': len(variants) == 1, 'variants': len(variants), 'texts': texts, 'targets': ['%s:%d' % t for t in targets]})
    return texts[0], variants


def time_left(): return DEADLINE - time.time()


def guarded(tag, fn, *args):
    """One fault mode failing must not cost the other mode its trials; the failure is recorded, never hidden."""
    try: fn(*args); record(tag + '-mode', {'ok': True})
    except Exception as e: record(tag + '-mode', {'ok': False, 'error': '%s: %s' % (type(e).__name__, e), 'traceback': traceback.format_exc()[-3000:]})


# --------------------------------------------------------------------------- Dynamo
def dyn_instances():
    try:
        h = json.loads(get('http://dynamo-frontend:8000/health?instances=true'))
        return sum(1 for x in h.get('instances', []) if 'generate' in json.dumps(x))
    except Exception: return -1


def wait_instances(pred, t):
    t0 = time.time(); seen = []
    while time.time() - t0 < t:
        c = dyn_instances(); seen.append(c)
        if pred(c): return time.time() - t0, c
        time.sleep(0.5)
    return time.time() - t0, seen[-1] if seen else None


def phase_dynamo():
    wait_ready('dynamo-worker', 2); s, c = wait_instances(lambda c: c >= 2, 600); need(c is not None and c >= 2, 'dynamo: 2 instances not registered (last count %s)' % c)
    wait_url('http://dynamo-frontend:8000/v1/models', pred=lambda b: MODEL.encode() in b)
    body = {'model': MODEL, 'prompt': PROMPT, 'max_tokens': MAX_TOKENS, 'temperature': 0, 'stream': True}
    ref, variants = references('dynamo', [('dynamo-frontend', 8000)] * 4, body)
    for mode in FAULTS: guarded('dynamo-' + mode, dynamo_trials, mode, body, ref, variants)
    try: record('dynamo-metrics', [l for l in get('http://dynamo-frontend:8000/metrics', 5).decode().splitlines() if 'migration' in l])
    except Exception as e: record('dynamo-metrics', 'unavailable: %s' % e)


def dynamo_trials(mode, body, ref, variants):
    stale = []; tag = 'dynamo-%s' % mode
    for i in range(N['dynamo']):
        if time_left() < 240: record(tag + '-stopped-at-deadline', {'trials_done': i}); break
        wait_instances(lambda c: c >= 2, 600)
        workers = wait_ready('dynamo-worker', 2); offs = {p['metadata']['name']: len(pod_log(p)) for p in workers}; st = {}
        def on_chunk(c):
            if c >= KILL_AFTER and 'kill_ns' not in st:
                for p in workers:
                    if b'Decode Request ID: ' in pod_log(p)[offs[p['metadata']['name']]:]:
                        st['victim'] = p; break
                need('victim' in st, 'dynamo: serving worker not identified from logs')
                st['kill_ns'], st['info'] = fault(st['victim'], mode); st['at'] = c
        o = stream('dynamo-frontend', 8000, body, on_chunk)
        need('kill_ns' in st, '%s trial %d: stream ended before the fault' % (tag, i))
        # Kubernetes recovery of capacity: stale instance leaves discovery, then the replacement/restarted worker registers
        gone_s, c1 = wait_instances(lambda c: 0 <= c <= 1, 180)
        t0 = time.time(); info = fault_done(st['victim'], mode, st['info']); wait_ready('dynamo-worker', 2); back_s, c2 = wait_instances(lambda c: c >= 2, 600)
        s = summarise(o, ref, variants, st['kill_ns'], st['at']); v = st['victim']['metadata']
        s.update(trial=i, fault=info, victim=v['name'], victim_uid=v['uid'], delete_sent_unix_ns=st['kill_ns']); record('%s-trial-%02d' % (tag, i), s)
        stale.append({'trial': i, 'stale_instance_s': gone_s, 'removed': c1 is not None and 0 <= c1 <= 1, 'replacement_registered_s': (time.time() - t0) + gone_s, 'count': c2})
        record(tag + '-capacity', stale)


# --------------------------------------------------------------------------- ft-llm coordinator (recompute) on vLLM
def coord_pod(i, a, b, stock=False):
    """stock=False: patched coordinator with recompute recovery to b. stock=True: unmodified llm-d-router 647ca7ca (U0), gateway a only."""
    tid = i if isinstance(i, str) else 't%02d' % i
    d = pathlib.Path('/host/trials') / RUN / tid; d.mkdir(parents=True, exist_ok=True)
    cfg = {'log_level': 2, 'tracing': False, 'server': {'listen_addr': '0.0.0.0:8080', 'metrics_port': 0, 'secure_serving': False, 'read_timeout': '120s', 'shutdown_timeout': '3s', 'drain_timeout': '0s', 'max_request_body_size': 1},
           'gateway': {'address': 'http://%s:8000' % a['status']['podIP'], 'timeout': '120s', 'max_idle_conns_per_host': 2, 'idle_conn_timeout': '30s'},
           'pipeline': {'use_openai_format': True, 'steps': [{'type': 'decode', 'params': {'force_stream': False}}]}}
    (d / 'coordinator.json').write_text(json.dumps(cfg))
    (d / 'workers.json').write_text(json.dumps({'workers': [{'pod_uid': p['metadata']['uid'], 'endpoint': 'http://%s:8000' % p['status']['podIP']} for p in (a, b)]}))
    name = 'coordinator-' + tid.replace('_', '-'); sub = '/host/trials/%s/%s' % (RUN, tid)
    binary, sha = ('/host/bin/coordinator-upstream', os.environ['U0_SHA']) if stock else ('/host/bin/coordinator', os.environ['COORD_SHA'])
    extra = '' if stock else '--experimental-recompute-workers %s/workers.json --experimental-recompute-audit %s/audit.jsonl ' % (sub, sub)
    pod = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'labels': {'app': 'coordinator'}},
           'spec': {'restartPolicy': 'Never', 'nodeSelector': {'cloud.google.com/gke-nodepool': 'gpu'}, 'securityContext': {'runAsUser': 0},
                    'tolerations': [{'key': 'nvidia.com/gpu', 'operator': 'Exists', 'effect': 'NoSchedule'}],
                    'containers': [{'name': 'c', 'image': os.environ['IMAGE'], 'command': ['bash', '-c',
                        'set -e; cp %s /tmp/coordinator; chmod +x /tmp/coordinator; echo "%s  /tmp/coordinator" | sha256sum -c; '
                        'exec /tmp/coordinator --config %s/coordinator.json %s'
                        '--secure-serving=false --metrics-port=0 --tracing=false' % (binary, sha, sub, extra)],
                        'ports': [{'containerPort': 8080}], 'readinessProbe': {'httpGet': {'path': '/readyz', 'port': 8080}, 'periodSeconds': 1},
                        'resources': {'requests': {'cpu': '500m', 'memory': '256Mi'}},
                        'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}],
                    'volumes': [{'name': 'host', 'hostPath': {'path': '/var/lib/ftllm', 'type': 'Directory'}}]}}
    k8s('POST', '/api/v1/namespaces/%s/pods' % NS, pod)
    end = time.time() + 120
    while time.time() < end:
        p = k8s('GET', '/api/v1/namespaces/%s/pods/%s' % (NS, name))
        if ready(p): return p, d
        need(p['status'].get('phase') not in ('Failed', 'Succeeded'), 'coordinator pod exited: %s' % p['status'])
        time.sleep(0.5)
    raise RuntimeError('coordinator not ready')


def drop(name):
    k8s('DELETE', '/api/v1/namespaces/%s/pods/%s' % (NS, name), {'gracePeriodSeconds': 0}, raw=True)
    end = time.time() + 60
    while time.time() < end and k8s('GET', '/api/v1/namespaces/%s/pods/%s' % (NS, name), raw=True)[0] == 200: time.sleep(0.5)


def phase_ftllm():
    a = wait_ready('ft-a', 1)[0]; b = wait_ready('ft-b', 1)[0]
    for p in (a, b): wait_url('http://%s:8000/v1/models' % p['status']['podIP'])
    body = {'model': MODEL, 'prompt': PROMPT, 'max_tokens': MAX_TOKENS, 'temperature': 0, 'stream': True}
    cp, d = coord_pod(99, a, b); ip = cp['status']['podIP']
    ref, variants = references('ftllm', [(ip, 8080)] * 4 + [(b['status']['podIP'], 8000)], body); drop(cp['metadata']['name'])
    for mode in FAULTS: guarded('ftllm-' + mode, ftllm_trials, mode, body, ref, variants)


def ftllm_trials(mode, body, ref, variants):
    tag = 'ftllm-%s' % mode
    for i in range(N['ftllm']):
        if time_left() < 180: record(tag + '-stopped-at-deadline', {'trials_done': i}); break
        a = wait_ready('ft-a', 1)[0]; b = wait_ready('ft-b', 1)[0]; wait_url('http://%s:8000/v1/models' % a['status']['podIP'])
        cp, d = coord_pod('%s-%02d' % (tag, i), a, b); ip = cp['status']['podIP']; st = {}
        def on_chunk(c):
            if c >= KILL_AFTER and 'kill_ns' not in st: st['kill_ns'], st['info'] = fault(a, mode); st['at'] = c
        o = stream(ip, 8080, body, on_chunk)
        need('kill_ns' in st, '%s trial %d: stream ended before the fault' % (tag, i))
        s = summarise(o, ref, variants, st['kill_ns'], st['at'])
        audit = d / 'audit.jsonl'; s['audit'] = [json.loads(l) for l in audit.read_text().splitlines()] if audit.exists() else None
        drop(cp['metadata']['name']); t0 = time.time(); info = fault_done(a, mode, st['info'])
        s.update(trial=i, fault=info, victim=a['metadata']['name'], victim_uid=a['metadata']['uid'], survivor_uid=b['metadata']['uid'], delete_sent_unix_ns=st['kill_ns'])
        record('%s-trial-%02d' % (tag, i), s)
        wait_ready('ft-a', 1); record('%s-replacement-%02d' % (tag, i), {'replacement_ready_s': time.time() - t0})


# --------------------------------------------------------------------------- U0: STOCK llm-d coordinator (647ca7ca) + client retry
def phase_u0():
    """As on AWS: coordinator-a (stock, gateway -> ft-a, the Pod the scheduler picked) serves the request; after the fault the
    client retries through coordinator-b (stock, gateway -> ft-b), modelling the EPP re-routing the retry to a live Pod with no
    endpoint-propagation delay (idealised; favours U0)."""
    a = wait_ready('ft-a', 1)[0]; b = wait_ready('ft-b', 1)[0]
    for p in (a, b): wait_url('http://%s:8000/v1/models' % p['status']['podIP'])
    body = {'model': MODEL, 'prompt': PROMPT, 'max_tokens': MAX_TOKENS, 'temperature': 0, 'stream': True}
    ca, _ = coord_pod('u0-ref-a', a, b, stock=True); cb, _ = coord_pod('u0-ref-b', b, a, stock=True)
    ref, variants = references('u0', [(ca['status']['podIP'], 8080)] * 2 + [(cb['status']['podIP'], 8080)] * 2, body)
    drop(ca['metadata']['name']); drop(cb['metadata']['name'])
    for mode in FAULTS: guarded('u0-' + mode, u0_trials, mode, body, ref, variants)


def u0_trials(mode, body, ref, variants):
    tag = 'u0-%s' % mode
    for i in range(N['u0']):
        if time_left() < 180: record(tag + '-stopped-at-deadline', {'trials_done': i}); break
        a = wait_ready('ft-a', 1)[0]; b = wait_ready('ft-b', 1)[0]; wait_url('http://%s:8000/v1/models' % a['status']['podIP'])
        ca, _ = coord_pod('%s-%02d-a' % (tag, i), a, b, stock=True); cb, _ = coord_pod('%s-%02d-b' % (tag, i), b, a, stock=True); st = {}
        def on_chunk(c):
            if c >= KILL_AFTER and 'kill_ns' not in st: st['kill_ns'], st['info'] = fault(a, mode); st['at'] = c
        first = stream(ca['status']['podIP'], 8080, body, on_chunk); detect_ns = first['end_ns']
        need('kill_ns' in st, '%s trial %d: stream ended before the fault' % (tag, i))
        retry = stream(cb['status']['podIP'], 8080, body)
        s = summarise(retry, ref, variants, st['kill_ns'], 0); rt = [x for x, _, _ in retry['chunks']]
        drop(ca['metadata']['name']); drop(cb['metadata']['name']); t0 = time.time(); info = fault_done(a, mode, st['info'])
        s.update(trial=i, fault=info, victim=a['metadata']['name'], victim_uid=a['metadata']['uid'], delete_sent_unix_ns=st['kill_ns'],
                 first_attempt_error=first['error'], first_attempt_chunks=len(first['chunks']), first_attempt_finish=first['finish'], first_attempt_done=first['done'],
                 first_attempt_text=text(first), detection_s=(detect_ns - st['kill_ns']) / 1e9,
                 rto_first_token_s=((rt[0] - st['kill_ns']) / 1e9) if rt else None, wasted_tokens=len(first['chunks']),
                 coordinator='stock llm-d-router 647ca7cacd74de4fcc94b4717b72161de0f683b9', coordinator_sha256=os.environ['U0_SHA'])
        record('%s-trial-%02d' % (tag, i), s)
        wait_ready('ft-a', 1); record('%s-replacement-%02d' % (tag, i), {'replacement_ready_s': time.time() - t0})


# --------------------------------------------------------------------------- C0: ordinary Deployment replacement + client retry
def phase_c0():
    b = wait_ready('ft-b', 1)[0]
    body = {'model': MODEL, 'prompt': PROMPT, 'max_tokens': MAX_TOKENS, 'temperature': 0, 'stream': True}
    ref, variants = references('c0', [('ft-a', 8000)] * 2 + [('ft-b', 8000)] * 2, body)
    for i in range(N['c0']):
        if time_left() < 120: record('c0-stopped-at-deadline', {'trials_done': i}); break
        a = wait_ready('ft-a', 1)[0]; wait_url('http://ft-a:8000/v1/models'); st = {}
        def on_chunk(c):
            if c >= KILL_AFTER and 'kill_ns' not in st: st['kill_ns'], st['info'] = fault(a, 'delete'); st['at'] = c
        first = stream('ft-a', 8000, body, on_chunk); detect_ns = first['end_ns']
        need('kill_ns' in st, 'c0 trial %d: stream ended before the fault' % i)
        retry = stream('ft-b', 8000, body)  # retry on the survivor (the Service for A has no ready endpoint yet)
        s = summarise(retry, ref, variants, st['kill_ns'], 0)
        rt = [x for x, _, _ in retry['chunks']]
        s.update(trial=i, victim=a['metadata']['name'], delete_sent_unix_ns=st['kill_ns'], first_attempt_error=first['error'], first_attempt_chunks=len(first['chunks']),
                 first_attempt_finish=first['finish'], detection_s=(detect_ns - st['kill_ns']) / 1e9, rto_first_token_s=((rt[0] - st['kill_ns']) / 1e9) if rt else None,
                 wasted_tokens=len(first['chunks']))
        record('c0-trial-%02d' % i, s)
        t0 = time.time(); wait_ready('ft-a', 1); record('c0-replacement-%02d' % i, {'replacement_ready_s': time.time() - t0})


def main():
    env = {'run': RUN, 'prompt_tokens': len(PROMPT), 'max_tokens': MAX_TOKENS, 'kill_after_chunks': KILL_AFTER, 'image': os.environ['IMAGE'], 'deadline_unix': DEADLINE,
           'nodes': [n['metadata']['labels'] for n in k8s('GET', '/api/v1/nodes')['items']], 'n': N, 'VLLM_BATCH_INVARIANT': os.environ.get('VLLM_BATCH_INVARIANT'), 'accel': os.environ.get('ACCEL'),
           'phases': PHASES, 'faults': FAULTS, 'coordinator_rev': os.environ.get('COORD_REV'), 'coordinator_sha256': os.environ['COORD_SHA']}
    record('environment', env)
    for name, fn, up, down in (('dynamo', phase_dynamo, [('dynamo-worker', 2)], ['dynamo-worker', 'dynamo-frontend']),
                               ('ftllm', phase_ftllm, [('ft-a', 1), ('ft-b', 1)], []),
                               ('u0', phase_u0, [('ft-a', 1), ('ft-b', 1)], []),
                               ('c0', phase_c0, [], ['ft-a', 'ft-b'])):
        if name not in PHASES: continue
        try:
            for d, n in up: scale(d, n)
            fn(); record(name + '-phase', {'ok': True})
        except Exception as e:
            record(name + '-phase', {'ok': False, 'error': '%s: %s' % (type(e).__name__, e), 'traceback': traceback.format_exc()[-3000:]})
        for d in down:
            try: scale(d, 0)
            except Exception as e: print('scale-down failed', d, e, flush=True)
    record('driver-done', {'unix': time.time()})
    print('DRIVER_DONE', flush=True)
    while True: time.sleep(60)


if __name__ == '__main__':
    main()
