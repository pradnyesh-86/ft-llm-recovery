"""Comparison baseline: NVIDIA Dynamo request migration vs the ft-llm coordinator, SAME vLLM workers, one GPU.

Runs both systems in ONE Modal A10G container, no Kubernetes:

  phase dynamo : etcd + nats + `dynamo.frontend --router-mode round-robin --migration-limit 3`
                 + two `dynamo.vllm` workers (Qwen3-0.6B, bf16, --enforce-eager, --max-num-seqs 1)
  phase ftllm  : two plain `vllm serve` workers (same vLLM build, same flags)
                 + the ft-llm coordinator (coordinator/build.sh, recompute recovery; vLLM cannot restore KV)

Fault (both phases): SIGKILL of the serving worker's process group once the client has received 4
streamed chunks (no token barrier exists in vLLM, so the exact fault position is recorded, not fixed).
The serving worker is identified from the Dynamo worker log ("Decode Request ID: ", as Dynamo's own
migration test does) or, for ft-llm, is the coordinator's gateway target. Oracle (both phases): the full
streamed text (and token IDs where available) must equal an uninterrupted greedy run of the same system;
duplicates, gaps and divergence are recorded. RTO = kill -> end of the largest post-kill inter-chunk gap.

    modal run experiments/modal_dynamo/app.py --n 10 --prompt-spec prompts/long512.json --invariant
"""
import datetime, hashlib, json, os, pathlib, sys
import modal

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[1] if len(HERE.parents) > 1 else HERE  # inside the container the file is /root/app.py
MODEL = ROOT / 'models/Qwen3-0.6B'
PROMPTS = ROOT / 'experiments/aws_k8s/guest/prompts'
COORD = pathlib.Path(os.environ.get('FT_COORDINATOR', str(ROOT / 'build/coordinators/coordinator-linux-amd64.recovery')))
COORD_SHA = '14cd597d4fba1aaba8526423d34da53ba2a844ef441e56c6516b28ff1bb2e740'  # coordinator/build.sh output
STALE_WAIT_S = float(os.environ.get('FT_STALE_WAIT_S', '180'))
DYNAMO = '1.7.0'; ETCD = 'v3.7.4'; NATS = 'v2.15.3'

app = modal.App('ft-llm-dynamo-compare')
# CUDA devel base: vLLM 0.33's FlashInfer JIT-compiles kernels at engine start and needs nvcc (smoke3 failed on debian_slim).
image = (modal.Image.from_registry('nvidia/cuda:13.0.2-devel-ubuntu24.04', add_python='3.12')
         .apt_install('curl', 'procps', 'ca-certificates', 'build-essential', 'ninja-build')
         .env({'CUDA_HOME': '/usr/local/cuda'})
         .run_commands(f'curl -sSfL https://github.com/etcd-io/etcd/releases/download/{ETCD}/etcd-{ETCD}-linux-amd64.tar.gz | tar -xz -C /opt && ln -s /opt/etcd-{ETCD}-linux-amd64/etcd /usr/local/bin/etcd',
                       f'curl -sSfL https://github.com/nats-io/nats-server/releases/download/{NATS}/nats-server-{NATS}-linux-amd64.tar.gz | tar -xz -C /opt && ln -s /opt/nats-server-{NATS}-linux-amd64/nats-server /usr/local/bin/nats-server')
         .pip_install(f'ai-dynamo[vllm]=={DYNAMO}')
         .add_local_dir(str(MODEL), '/model', copy=False)
         .add_local_dir(str(PROMPTS), '/prompts', copy=False)
         .add_local_file(str(COORD), '/opt/coordinator-linux-amd64', copy=False))


def _sha(p): return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()


def _remote(n, prompt_spec, max_tokens, kill_after, invariant=False):
    import traceback
    if invariant: os.environ['VLLM_BATCH_INVARIANT'] = '1'  # inherited by every worker process
    OUT = pathlib.Path('/out'); rec = {}
    try:
        _run(n, prompt_spec, max_tokens, kill_after, rec); rec['environment']['VLLM_BATCH_INVARIANT'] = os.environ.get('VLLM_BATCH_INVARIANT', '0')
    except Exception as e:
        rec['error'] = '%s: %s' % (type(e).__name__, e); rec['traceback'] = traceback.format_exc()[-4000:]
    finally:
        import subprocess as sp
        for pp in rec.pop('_procs', []):
            try: os.killpg(pp.pid, 9)
            except Exception: pass
        if (OUT / 'logs').exists():
            for f in (OUT / 'logs').iterdir(): rec['log-' + f.stem] = f.read_text(errors='replace')[-30000:]
    return json.dumps(rec, default=str)


def _run(n, prompt_spec, max_tokens, kill_after, rec):
    import http.client, re, shutil, signal, subprocess, time, uuid
    from urllib.request import urlopen
    OUT = pathlib.Path('/out'); OUT.mkdir(); LOG = OUT / 'logs'; LOG.mkdir()
    procs = []; rec['_procs'] = procs
    def record(k, v): rec[k] = v
    def need(ok, why):
        if not ok: raise RuntimeError(why)
    spec = json.loads(pathlib.Path('/prompts/' + pathlib.Path(prompt_spec).name).read_text()); PROMPT = spec['prompt_ids']
    shutil.copy('/opt/coordinator-linux-amd64', '/tmp/coordinator'); os.chmod('/tmp/coordinator', 0o755)
    need(_sha('/tmp/coordinator') == COORD_SHA, 'coordinator artifact mismatch')
    import vllm, torch
    env_info = {'nvidia_smi': subprocess.run(['nvidia-smi', '--query-gpu=name,driver_version,memory.total', '--format=csv,noheader'], capture_output=True, text=True).stdout.strip(),
                'torch': torch.__version__, 'cuda': torch.version.cuda, 'vllm': vllm.__version__, 'dynamo': DYNAMO, 'etcd': ETCD, 'nats': NATS,
                'prompt_spec': prompt_spec, 'prompt_tokens': len(PROMPT), 'max_tokens': max_tokens, 'kill_after_chunks': kill_after,
                'model_safetensors_sha256': _sha('/model/model.safetensors'), 'coordinator_sha256': COORD_SHA}
    record('environment', env_info)

    def start(name, argv, env=None):
        f = open(LOG / (name + '.log'), 'ab')
        p = subprocess.Popen(argv, stdout=f, stderr=subprocess.STDOUT, env=dict(os.environ, **(env or {})), start_new_session=True)
        p.name = name; p.logf = LOG / (name + '.log'); procs.append(p); return p
    def kill(p):
        try: os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError: pass
        p.wait(30)
    def wait_url(url, t=600, pred=lambda b: True):
        end = time.time() + t
        while time.time() < end:
            try:
                with urlopen(url, timeout=2) as r:
                    b = r.read()
                    if pred(b): return b
            except Exception: pass
            time.sleep(1)
        raise RuntimeError('timeout waiting for ' + url)

    def stream(port, body, on_chunk=None):
        """Returns {'chunks':[(t_ns,text,ids)], 'finish':[..], 'done':n, 'status':int, 'error':str|None, 'start_ns'}."""
        out = {'chunks': [], 'finish': [], 'done': 0, 'error': None, 'start_ns': time.time_ns()}
        c = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
        try:
            c.request('POST', '/v1/completions', json.dumps(body), {'Content-Type': 'application/json'}); r = c.getresponse(); out['status'] = r.status
            if r.status != 200: out['error'] = r.read(2000).decode(errors='replace'); return out
            buf = b''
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

    def summarise(o, ref_text, ref_ids, kill_ns, at_kill):
        text = ''.join(t for _, t, _ in o['chunks']); ids = [x for _, _, i in o['chunks'] for x in (i or [])]
        ts = [t for t, _, _ in o['chunks']]
        post = [k for k, t in enumerate(ts) if t > kill_ns] if kill_ns else []
        gaps = [(ts[k] - (ts[k - 1] if k > 0 else kill_ns), k) for k in post]
        gmax, kres = max(gaps) if gaps else (None, None)
        div = next((k for k, (a, b) in enumerate(zip(text, ref_text)) if a != b), None if len(text) == len(ref_text) else min(len(text), len(ref_text)))
        return {'text_match': text == ref_text, 'ids_match': (ids == ref_ids) if ref_ids else None, 'first_char_divergence': div,
                'chars': len(text), 'ref_chars': len(ref_text), 'chunks': len(ts), 'finish': o['finish'], 'done': o['done'], 'status': o.get('status'), 'error': o['error'],
                'chunks_at_kill': at_kill, 'rto_s': ((ts[kres] - kill_ns) / 1e9) if kres is not None else None, 'max_post_kill_gap_s': (gmax / 1e9) if gmax else None,
                'text': text, 'token_ids': ids, 'chunk_unix_ns': ts}

    def trial_loop(system, port, body, pick_victim, restore, pretrial=lambda: None, extra_ref_ports=()):
        refs = [stream(port, body) for _ in range(4)] + [stream(p2, body) for p2 in extra_ref_ports]
        for k, r in enumerate(refs): need(r['error'] is None and r['done'] == 1 and len(r['finish']) == 1, '%s reference run %d failed: %s' % (system, k, r['error']))
        texts = [''.join(t for _, t, _ in r['chunks']) for r in refs]
        ref_text = texts[0]; ref_ids = [x for _, _, i in refs[0]['chunks'] for x in (i or [])]
        variants = sorted(set(texts), key=texts.index)
        record(system + '-reference', {'deterministic': len(variants) == 1, 'variants': len(variants), 'texts': texts, 'text': ref_text, 'token_ids': ref_ids,
                                       'ports': [port] * 4 + list(extra_ref_ports), 'finish': refs[0]['finish'], 'chunks': len(refs[0]['chunks'])})
        rows = []
        for i in range(n):
            st = {}; pretrial()
            def on_chunk(c):
                if c >= kill_after and 'kill_ns' not in st:
                    victim = pick_victim(st); st['kill_ns'] = time.time_ns(); os.killpg(victim.pid, signal.SIGKILL); st['victim'] = victim.name; st['at'] = c
            st['t0'] = time.time_ns(); o = stream(port, body, on_chunk)
            need('kill_ns' in st, '%s trial %d: stream ended before the fault (%d chunks)' % (system, i, len(o['chunks'])))
            s = summarise(o, ref_text, ref_ids, st['kill_ns'], st['at']); clean = s['done'] == 1 and len(s['finish']) == 1 and s['error'] is None
            s.update(trial=i, victim=st['victim'], kill_unix_ns=st['kill_ns'], matches_variant=[k for k, v in enumerate(variants) if v == s['text']],
                     exact=s['text_match'] and clean, matches_any_reference=(s['text'] in variants) and clean, contract=clean)
            rows.append(s); record('%s-trial-%02d' % (system, i), s)
            restore(st)
        record(system + '-rows', [{k: v for k, v in r.items() if k not in ('text', 'token_ids', 'chunk_unix_ns')} for r in rows])

    # ------------------------------------------------------------------ phase dynamo
    ETC = {'ETCD_ENDPOINTS': 'http://127.0.0.1:2379', 'NATS_SERVER': 'nats://127.0.0.1:4222', 'DYN_LOG': 'debug', 'DYN_HEALTH_CHECK_ENABLED': 'false'}
    etcd = start('etcd', ['etcd', '--data-dir', '/tmp/etcd', '--listen-client-urls', 'http://127.0.0.1:2379', '--advertise-client-urls', 'http://127.0.0.1:2379'], {'ALLOW_NONE_AUTHENTICATION': 'yes'})
    nats = start('nats', ['nats-server', '-js', '-a', '127.0.0.1', '-p', '4222', '--store_dir', '/tmp/nats'])
    time.sleep(3)
    fe = start('frontend', [sys.executable, '-m', 'dynamo.frontend', '--http-port', '8000', '--router-mode', 'round-robin', '--migration-limit', '3'], ETC)
    wport = [9100]
    def dyn_worker(tag):
        wport[0] += 1
        return start('dynamo-' + tag, [sys.executable, '-m', 'dynamo.vllm', '--model', '/model', '--served-model-name', 'Qwen/Qwen3-0.6B', '--enforce-eager',
                                       '--max-model-len', '2048', '--max-num-seqs', '1', '--gpu-memory-utilization', '0.30', '--master-port', str(wport[0] + 20000)],
                     dict(ETC, DYN_SYSTEM_PORT=str(wport[0]), DYN_SYSTEM_ENABLED='true'))
    workers = {'w1': dyn_worker('w1')}  # started one at a time: concurrent memory profiling under-reports free memory (smoke4)
    last_health = {}
    def instances():
        try:
            with urlopen('http://127.0.0.1:8000/health?instances=true', timeout=2) as r: h = json.load(r)
            last_health['v'] = h
            return sum(1 for x in h.get('instances', []) if 'generate' in json.dumps(x))
        except Exception as e: last_health['v'] = repr(e); return 0
    def wait_two(t=420, want=2):
        end = time.time() + t
        while time.time() < end:
            if instances() >= want: return
            if any(p.poll() is not None for p in workers.values()): raise RuntimeError('dynamo worker exited: ' + ','.join('%s=%s' % (k, p.poll()) for k, p in workers.items()))
            time.sleep(2)
        record('dynamo-last-health', last_health.get('v'))
        raise RuntimeError('dynamo: two worker instances not registered')
    wait_two(want=1); workers['w2'] = dyn_worker('w2'); wait_two(); wait_url('http://127.0.0.1:8000/v1/models', pred=lambda b: b'Qwen' in b)
    body_ids = {'model': 'Qwen/Qwen3-0.6B', 'prompt': PROMPT, 'max_tokens': max_tokens, 'temperature': 0, 'stream': True}
    probe = stream(8000, body_ids); prompt_mode = 'token_ids'
    if probe['error'] is not None or probe['done'] != 1:
        from transformers import AutoTokenizer
        tok = AutoTokenizer.from_pretrained('/model'); body_ids = dict(body_ids, prompt=tok.decode(PROMPT)); prompt_mode = 'text (token-ID prompt rejected: %s)' % (probe['error'] or '')[:200]
    record('dynamo-prompt-mode', prompt_mode)
    offsets = {}
    def dyn_victim(st):
        # the serving worker logged "Decode Request ID: <id>" since the last offsets
        for name, p in workers.items():
            data = p.logf.read_bytes()[offsets.get(name, 0):]
            if b'Decode Request ID: ' in data: return p
        raise RuntimeError('dynamo: serving worker not identified from logs')
    def dyn_restore(st):
        victim = [k for k, p in workers.items() if p.name == st['victim']][0]
        workers[victim].wait(30)
        # n10 runs: every trial after a restore 503'd on migration -> the frontend still listed the SIGKILLed instance.
        # Gate the next trial on the dead instance leaving discovery (time recorded), then add the replacement.
        t = time.time(); seen = []
        while time.time() - t < STALE_WAIT_S:
            c = instances(); seen.append(c)
            if c <= 1: break
            time.sleep(0.5)
        stale.append({'after_trial': len(stale), 'victim': st['victim'], 'stale_s': time.time() - t, 'removed': seen[-1] <= 1, 'last_count': seen[-1]})
        workers[victim] = dyn_worker(victim + 'r%d' % len(procs)); wait_two()
    stale = []; rec['dynamo-stale-instance'] = stale
    def dyn_pretrial():
        for name, p in workers.items(): offsets[name] = p.logf.stat().st_size
    trial_loop('dynamo', 8000, body_ids, dyn_victim, dyn_restore, dyn_pretrial)
    try:
        with urlopen('http://127.0.0.1:8000/metrics', timeout=5) as r: record('dynamo-metrics', [l for l in r.read().decode().splitlines() if 'migration' in l])
    except Exception as e: record('dynamo-metrics', 'unavailable: %s' % e)
    for p in list(procs): kill(p)
    procs.clear(); time.sleep(5)

    # ------------------------------------------------------------------ phase ftllm (same vLLM, plain server)
    def vllm_worker(tag, port):
        return start('vllm-' + tag, [sys.executable, '-m', 'vllm.entrypoints.openai.api_server', '--model', '/model', '--served-model-name', 'Qwen/Qwen3-0.6B', '--enforce-eager',
                                     '--max-model-len', '2048', '--max-num-seqs', '1', '--gpu-memory-utilization', '0.30', '--host', '127.0.0.1', '--port', str(port)])
    A = vllm_worker('a0', 8101); wait_url('http://127.0.0.1:8101/v1/models'); B = vllm_worker('b0', 8102); wait_url('http://127.0.0.1:8102/v1/models')
    cfgd = pathlib.Path('/tmp/cfg'); cfgd.mkdir()
    cfg = {'log_level': 2, 'tracing': False, 'server': {'listen_addr': '127.0.0.1:8080', 'metrics_port': 0, 'secure_serving': False, 'read_timeout': '120s', 'shutdown_timeout': '3s', 'drain_timeout': '0s', 'max_request_body_size': 1},
           'gateway': {'address': 'http://127.0.0.1:8101', 'timeout': '120s', 'max_idle_conns_per_host': 2, 'idle_conn_timeout': '30s'},
           'pipeline': {'use_openai_format': True, 'steps': [{'type': 'decode', 'params': {'force_stream': False}}]}}
    (cfgd / 'coordinator.json').write_text(json.dumps(cfg))
    (cfgd / 'workers.json').write_text(json.dumps({'workers': [{'pod_uid': str(uuid.uuid4()), 'endpoint': 'http://127.0.0.1:8101'}, {'pod_uid': str(uuid.uuid4()), 'endpoint': 'http://127.0.0.1:8102'}]}))
    coord = {}
    def start_coord():
        k = len(procs); audit = OUT / ('audit-%d' % k)
        coord['p'] = start('coordinator-%d' % k, ['/tmp/coordinator', '--config', str(cfgd / 'coordinator.json'), '--experimental-recompute-workers', str(cfgd / 'workers.json'),
                                                  '--experimental-recompute-audit', str(audit), '--secure-serving=false', '--metrics-port=0', '--tracing=false'])
        coord['audit'] = audit; wait_url('http://127.0.0.1:8080/readyz', t=60)
    start_coord()
    body = {'model': 'Qwen/Qwen3-0.6B', 'prompt': PROMPT, 'max_tokens': max_tokens, 'temperature': 0, 'stream': True}
    state = {'A': A}
    def ft_victim(st): return state['A']  # the coordinator's gateway target is always worker A
    def ft_restore(st):
        a = coord['audit']
        record('ftllm-audit-%02d' % len([k for k in rec if k.startswith('ftllm-audit')]), [json.loads(l) for l in a.read_text().splitlines()] if a.exists() else None)
        kill(coord['p']); state['A'].wait(30)
        state['A'] = vllm_worker('a%d' % len(procs), 8101); wait_url('http://127.0.0.1:8101/v1/models'); start_coord()
    trial_loop('ftllm', 8080, body, ft_victim, ft_restore, extra_ref_ports=(8102,))  # + B direct: the recovery continues on B
    for p in list(procs): kill(p)


@app.function(gpu='A10G', timeout=3600, cpu=4, memory=32768, image=image)
def compare_a10(n, prompt_spec, max_tokens, kill_after, invariant=False):
    return _remote(n, prompt_spec, max_tokens, kill_after, invariant)


@app.local_entrypoint()
def main(n: int = 10, prompt_spec: str = 'prompts/long512.json', max_tokens: int = 128, kill_after: int = 4, label: str = '', invariant: bool = False):
    import subprocess
    if _sha(COORD) != COORD_SHA: raise SystemExit('local coordinator artifact mismatch')
    ft = subprocess.check_output(['git', '-C', str(ROOT), 'rev-parse', 'HEAD'], text=True).strip()
    dirty = subprocess.check_output(['git', '-C', str(ROOT), 'status', '--porcelain', '--', 'experiments/modal_dynamo'], text=True).strip()
    ts = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%MZ')
    out = ROOT / 'results' / ('%s-modal-dynamo-compare%s' % (ts, '-' + label if label else '')); out.mkdir(parents=False, exist_ok=False); (out / 'raw').mkdir()
    (out / 'manifest.json').write_text(json.dumps({'schema': 'ft-llm/modal-dynamo-compare/v1', 'created_utc': ts, 'commits': {'repo': ft, 'coordinator': {'upstream': '647ca7cacd74de4fcc94b4717b72161de0f683b9', 'patch_sha256': hashlib.sha256((ROOT / 'coordinator/llm-d-router-recovery.patch').read_bytes()).hexdigest()}, 'pinning': 'unpinned' if dirty else 'pinned'},
        'params': {'n': n, 'prompt_spec': prompt_spec, 'max_tokens': max_tokens, 'kill_after': kill_after, 'VLLM_BATCH_INVARIANT': invariant}, 'dynamo': DYNAMO, 'coordinator_sha256': COORD_SHA,
        'authority': os.environ.get('AUTHORITY', 'operator-initiated run')}, indent=2) + '\n')
    t0 = datetime.datetime.now(datetime.timezone.utc)
    try: recs = json.loads(compare_a10.remote(n, prompt_spec, max_tokens, kill_after, invariant))
    except Exception as e: (out / 'raw/remote-error.txt').write_text('%s: %s\n' % (type(e).__name__, e)); raise
    if 'error' in recs: (out / 'raw/remote-error.txt').write_text(recs['error'] + '\n' + recs.get('traceback', ''))
    for k, v in recs.items(): (out / 'raw' / (k + ('.log' if k.startswith('log-') else '.json'))).write_text(v if k.startswith('log-') else json.dumps(v) + '\n')
    (out / 'raw/wallclock.json').write_text(json.dumps({'start_utc': t0.isoformat(), 'seconds': (datetime.datetime.now(datetime.timezone.utc) - t0).total_seconds()}) + '\n')
    summ = {s: [{k: r[k] for k in ('exact', 'matches_any_reference', 'rto_s', 'chunks_at_kill', 'first_char_divergence')} for r in recs.get(s + '-rows', [])] for s in ('dynamo', 'ftllm')}
    print(json.dumps({'out': str(out), 'error': recs.get('error'), 'summary': summ}))
