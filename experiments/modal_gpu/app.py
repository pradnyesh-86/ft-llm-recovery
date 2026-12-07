"""GPU validation on Modal: recompute vs KV-restore recovery with the reference worker.

Platform: ONE Modal GPU container. No Kubernetes. Two real Qwen3-0.6B worker processes
(experiments/aws_k8s/guest/image/service.py with DEVICE=cuda) and the real coordinator binary
(llm-d-router 647ca7ca + coordinator/llm-d-router-recovery.patch, linux/amd64, sha256 pinned) as local processes on distinct loopback IPs.
Fault: SIGKILL of worker process A after 4 committed tokens (process failure, NOT a Pod deletion).

Stages (all on the same GPU, same container):
  calibrate  direct vs coordinator; identical output becomes the GPU reference (references are per platform)
  overhead   direct / coordinator / coordinator_noaudit, n per path (default 20)
  trials     N x {healthy, recompute, restore}; each trial uses fresh worker processes and a fresh coordinator
  prefix     in-process micro-benchmark: prefill (=recompute) vs checkpoint restore over prefix lengths

    modal run experiments/modal_gpu/app.py --n 10 --gpu A10

The local entrypoint writes results/<ts>-modal-gpu/ (manifest.json, raw/, evidence/, summary.md is written
by the operator after review). It refuses to overwrite.
"""
import datetime, hashlib, json, os, pathlib, sys

import modal

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[1] if len(HERE.parents) > 1 else HERE  # inside the container the file is /root/app.py
GUEST = ROOT / 'experiments/aws_k8s/guest'
MODEL = ROOT / 'models/Qwen3-0.6B'
COORD = pathlib.Path(os.environ.get('FT_COORDINATOR', str(ROOT / 'build/coordinators/coordinator-linux-amd64.recovery')))
COORD_SHA = '14cd597d4fba1aaba8526423d34da53ba2a844ef441e56c6516b28ff1bb2e740'  # coordinator/build.sh output

image = (modal.Image.debian_slim(python_version='3.12')
         .pip_install('torch==2.6.0', index_url='https://download.pytorch.org/whl/cu124')
         .pip_install('transformers==4.51.3', 'safetensors==0.8.0', 'numpy')
         .env({'HF_HUB_OFFLINE': '1', 'TRANSFORMERS_OFFLINE': '1', 'TOKENIZERS_PARALLELISM': 'false', 'PYTHONUNBUFFERED': '1'})
         .add_local_dir(str(MODEL), '/model', copy=False)
         .add_local_dir(str(GUEST), '/guest', copy=False, ignore=['__pycache__', '*.pyc', 'test_*'])
         .add_local_file(str(COORD), '/opt/coordinator-linux-amd64', copy=False))
app = modal.App('ft-llm-gpu-validation', image=image)


def _sha(p):
    return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()


# ----------------------------------------------------------------------------- remote side
def _remote(n, n_overhead, prefix_lengths, prefix_reps, device, prompt_spec='', warm=False):
    import signal, subprocess, time, uuid, shutil, statistics
    from urllib.request import urlopen
    # Long-prompt runs: a committed prompts/longN.json replaces client-reference.json in a private copy of the guest
    shutil.copytree('/guest', '/tmp/guest')
    if prompt_spec:
        if not (prompt_spec.startswith('prompts/long') and prompt_spec.endswith('.json')): raise RuntimeError('bad prompt_spec')
        shutil.copy('/tmp/guest/' + prompt_spec, '/tmp/guest/client-reference.json')
    sys.path.insert(0, '/tmp/guest')
    import client, overhead, trials
    from kvprotect.real_recovery_smoke import observe_stream, HTTPTransport
    from kvprotect.recovery_acceptance import verify_audit
    OUT = pathlib.Path('/out'); OUT.mkdir(); CK = OUT / 'checkpoints'; CK.mkdir()
    shutil.copy('/opt/coordinator-linux-amd64', '/tmp/coordinator'); os.chmod('/tmp/coordinator', 0o755)
    need = client.need
    need(_sha('/tmp/coordinator') == COORD_SHA, 'coordinator artifact mismatch')
    SPEC, PROMPT = client.SPEC, client.PROMPT
    records = {}
    def record(name, data):
        need(name not in records, 'duplicate record ' + name); records[name] = data
    env_info = {'nvidia_smi': subprocess.run(['nvidia-smi', '--query-gpu=name,driver_version,memory.total', '--format=csv,noheader'], capture_output=True, text=True).stdout.strip() if device == 'cuda' else None,
                'python': sys.version.split()[0]}
    import torch, transformers
    env_info.update(torch=str(torch.__version__), cuda=str(torch.version.cuda), transformers=transformers.__version__, device=device,
                    gpu=torch.cuda.get_device_name(0) if device == 'cuda' else None, coordinator_sha256=COORD_SHA,
                    service_py_sha256=_sha('/tmp/guest/image/service.py'), prompt_spec=prompt_spec or 'client-reference.json', client_reference_sha256=_sha('/tmp/guest/client-reference.json'), model_safetensors_sha256=_sha('/model/model.safetensors'))
    record('environment', env_info)
    procs = []
    ip_counter = [1]
    def next_ip():
        ip_counter[0] += 1; need(ip_counter[0] < 250, 'ip pool'); return '127.0.0.%d' % ip_counter[0]
    def wait_http(url, t=180):
        end = time.monotonic() + t
        while time.monotonic() < end:
            try:
                with urlopen(url, timeout=1) as r:
                    if r.status == 200: return
            except Exception: pass
            time.sleep(0.25)
        raise RuntimeError('not ready: ' + url)
    def worker(name, run_id, mode, ordinal=1, source_uid=None):
        d = OUT / name; d.mkdir(); uid = str(uuid.uuid4()); ip = next_ip()
        env = dict(os.environ, RUN_ID=run_id, POD_UID=uid, WORKER_MODE=mode, SOURCE_ORDINAL=str(ordinal), CHECKPOINT_DIR=str(CK),
                   MODEL_DIR='/model', HOST=ip, PORT='8000', DEVICE=device, TORCH_THREADS='2', DESIGNATED_PROMPT_IDS=json.dumps(PROMPT), WARMUP_FORWARD='1' if warm else '0')
        if source_uid: env['SOURCE_POD_UID'] = source_uid
        f = open(d / 'events', 'w'); p = subprocess.Popen([sys.executable, '-Bu', '/tmp/guest/image/service.py'], env=env, stdout=f, stderr=subprocess.STDOUT)
        procs.append(p); w = {'name': name, 'uid': uid, 'ip': ip, 'role': name.split('-')[0] + '-' + name.split('-')[1], 'proc': p, 'image': 'modal-process'}
        wait_http('http://%s:8000/health' % ip); return w
    def stop(w):
        p = w['proc']
        if p.poll() is None: p.kill(); p.wait(10)
    def fake_pod(w, ns='modal-gpu'):
        return {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'namespace': ns, 'name': w['name'], 'uid': w['uid']},
                'status': {'phase': 'Running', 'podIP': w['ip'], 'conditions': [{'type': 'Ready', 'status': 'True'}]}}
    port = [8080]
    def coordinator(label, a, b, audit=True):
        d = OUT / ('coord-' + label); d.mkdir(); args = []
        for k, w in (('a', a), ('b', b)):
            f = d / (k + '.json'); f.write_text(json.dumps(fake_pod(w))); args += ['--' + k + '-pod', str(f), '--' + k + '-name', w['name'], '--' + k + '-uid', w['uid']]
        port[0] += 1
        subprocess.run([sys.executable, '-B', '/tmp/guest/render.py', '--out', str(d / 'cfg'), '--namespace', 'modal-gpu', '--listen-ip', '127.0.0.1', '--listen-port', str(port[0])] + args, check=True, timeout=10, capture_output=True)
        cmd = ['/tmp/coordinator', '--config', str(d / 'cfg/coordinator.json'), '--experimental-recompute-workers', str(d / 'cfg/workers.json')]
        auditf = None
        if audit:
            (d / 'audit').mkdir(); auditf = d / 'audit/events'; cmd += ['--experimental-recompute-audit', str(auditf)]
        cmd += ['--secure-serving=false', '--metrics-port=0', '--tracing=false']
        log = open(d / 'stderr.log', 'w'); p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT); procs.append(p)
        wait_http('http://127.0.0.1:%d/readyz' % port[0], 60)
        return 'http://127.0.0.1:%d' % port[0], auditf, p
    rows = trials.rows
    def events(w): return rows(OUT / w['name'] / 'events')

    # -- calibrate + overhead (healthy A, idle second worker B so the coordinator has two distinct workers)
    a = worker('decode-a-overhead', 'gpu-overhead', 'healthy'); b = worker('decode-b-overhead', 'gpu-overhead-b', 'healthy')
    url, audit, cp = coordinator('overhead', a, b); url_na, _, cp2 = coordinator('overhead-noaudit', a, b, audit=False)
    origins = {'direct': 'http://%s:8000' % a['ip'], 'coordinator': url, 'coordinator_noaudit': url_na}
    rs = {p: overhead.stream_once(p, origins[p], SPEC) for p in ('direct', 'coordinator')}
    d_ids, c_ids = rs['direct']['token_ids'], rs['coordinator']['token_ids']
    record('reference-calibration', {'pass': d_ids == c_ids and len(d_ids) == 20, 'ids': d_ids, 'coordinator_ids': c_ids, 'sha256': client.reference_digest(d_ids),
                                     'pinned_reference_ids': client.PINNED_REF, 'platform': 'modal ' + device})
    need(d_ids == c_ids and len(d_ids) == 20, 'GPU calibration direct != coordinator')
    client.set_reference(d_ids); REF = client.REF
    res = overhead.run_stage(origins, lambda p, o: overhead.stream_once(p, o, SPEC), REF, n=n_overhead)
    record('healthy-path-observation', {'n_per_path': n_overhead, 'rows': res['rows'], 'warmup': res['warmup'], 'paths': list(overhead.PATHS)})
    for x in (cp, cp2): x.kill(); x.wait(10)
    stop(a); stop(b)

    # -- repeated trials
    def kill_at_four(arm, a, b, auditf, sent):
        def barrier(ids):
            need(ids == REF[:4], 'wrong prefix')
            with urlopen('http://%s:8000/__ftllm__/status' % a['ip'], timeout=1) as r: st = json.load(r)
            need(st['phase'] == 'holding_four' and st['pod_uid'] == a['uid'], 'source not holding')
            t = time.time_ns(); os.kill(a['proc'].pid, signal.SIGKILL); sent.append(t)
        return barrier
    trial_rows = []
    for i in range(n):
        for arm in ('healthy', 'recompute', 'restore'):
            tag = '%s-%02d' % (arm, i); run_id = 'gpu-' + tag
            mode_b = 'restore' if arm == 'restore' else 'replay'
            a = worker('decode-a-' + tag, run_id, 'healthy' if arm == 'healthy' else 'source')
            b = worker('decode-b-' + tag, run_id, mode_b, source_uid=a['uid'])
            url, auditf, cpp = coordinator(tag, a, b)
            sent = []; body = {'model': SPEC['model'], 'prompt': PROMPT, 'max_tokens': 20, 'temperature': 0, 'n': 1, 'stream': True}
            row = {'arm': arm, 'i': i, 'pass': False}
            try:
                t0 = time.time_ns()
                with HTTPTransport().stream(url, body, 60) as resp:
                    wire = observe_stream(resp, PROMPT, 20, None if arm == 'healthy' else kill_at_four(arm, a, b, auditf, sent))
                wire['request_unix_ns'] = t0
                end = time.monotonic() + 3
                while time.monotonic() < end and not any(r['event'] == 'final' for r in rows(auditf)): time.sleep(0.02)
                rs_ = rows(auditf); src, dest = events(a), events(b)
                row.update(match=wire['token_ids'] == REF, finish=wire['finish_count'], done=wire['done_count'], tokens=len(wire['token_ids']),
                           ttft_s=(wire['token_unix_ns'][0] - t0) / 1e9, e2e_s=(wire['done_unix_ns'] - t0) / 1e9)
                need(row['match'] and row['finish'] == 1 and row['done'] == 1, 'stream/reference')
                if arm == 'healthy':
                    trials.healthy_audit(rs_, wire, a); need(len(dest) == 1 and trials.ones(src, 'loaded')['device'] == device, 'healthy worker')
                else:
                    need(len(sent) == 1, 'fault not injected'); v = verify_audit(auditf, wire, PROMPT, 20, a['uid'], b['uid'])
                    trials.validate_fault(v, rs_, sent[0]); obs = trials.recovery_observation(rs_, a, b, sent[0])
                    man = json.loads((CK / run_id / 'manifest.json').read_text())
                    ff = trials.ones(dest, 'first_forward'); loaded = trials.ones(dest, 'loaded'); need(loaded['device'] == device, 'device')
                    if arm == 'restore':
                        imp = trials.ones(dest, 'checkpoint_imported'); nn = len(PROMPT) + 3
                        need(imp['checkpoint_sha256'] == man['checkpoint_sha256'] and ff['cached_before'] == nn and ff['input_ids'] == REF[3:4], 'KV import not proven')
                    else:
                        rb = trials.ones(dest, 'prefix_recomputed'); need(rb['checkpoint_read'] is False and ff['cached_before'] == 0 and ff['input_ids'] == PROMPT, 'replay not proven')
                    kv = trials.kv_cost(arm, src, dest, man)
                    row.update(rto_server_s=(obs['first_replacement_unix_ns'] - sent[0]) / 1e9, rto_client_s=(wire['token_unix_ns'][4] - sent[0]) / 1e9,
                               epoch_from=obs['epoch_from'], epoch_to=obs['epoch_to'], attempt_failed_reason=obs['attempt_failed_reason'], kv=kv)
                row['pass'] = True
            except Exception as e:
                row['error'] = '%s: %s' % (type(e).__name__, str(e)[:160])
            finally:
                cpp.kill(); cpp.wait(10); stop(a); stop(b)
                record('trial-' + tag, {'row': row, 'worker_a_events': events(a), 'worker_b_events': events(b), 'audit': rows(auditf) if auditf else []})
            trial_rows.append(row)
    record('trial-rows', trial_rows)

    # -- prefix-length micro-benchmark (in-process; same engine code path semantics: prefill vs checkpoint import)
    from transformers import AutoModelForCausalLM, DynamicCache
    from safetensors.torch import save_file, load_file
    import random
    model = AutoModelForCausalLM.from_pretrained('/model', local_files_only=True, torch_dtype=torch.bfloat16, attn_implementation='eager', use_safetensors=True).to(device).eval()
    sync = (lambda: torch.cuda.synchronize()) if device == 'cuda' else (lambda: None)
    bench = []
    rng = random.Random(20261126)
    with torch.inference_mode():
        for L in prefix_lengths:
            ids = [rng.randrange(1000, 100000) for _ in range(L)]
            def prefill():
                c = DynamicCache(); out = model(input_ids=torch.tensor([ids], device=device), past_key_values=c, use_cache=True); sync(); return out.past_key_values
            prefill()  # warm-up per length
            for rep in range(prefix_reps):
                t = time.perf_counter(); cache = prefill(); t_re = time.perf_counter() - t
                pairs = cache.to_legacy_cache(); tensors = {f'{k}{j}': x.contiguous().cpu() for j, pr in enumerate(pairs) for k, x in zip(('k', 'v'), pr)}
                f = OUT / ('bench-%d.safetensors' % L)
                t = time.perf_counter(); save_file(tensors, str(f)); os.sync(); t_save = time.perf_counter() - t; nbytes = f.stat().st_size
                t = time.perf_counter(); data = load_file(str(f), device=device)
                c2 = DynamicCache.from_legacy_cache(tuple((data[f'k{j}'], data[f'v{j}']) for j in range(len(pairs))))
                out = model(input_ids=torch.tensor([[ids[-1]]], device=device), past_key_values=c2, use_cache=True, cache_position=torch.tensor([L], device=device)); sync()
                t_restore = time.perf_counter() - t
                t = time.perf_counter(); _ = model(input_ids=torch.tensor([[ids[-1]]], device=device), past_key_values=prefill(), use_cache=True, cache_position=torch.tensor([L], device=device)); sync(); t_re1 = time.perf_counter() - t
                bench.append({'prefix_tokens': L, 'rep': rep, 'recompute_prefill_s': t_re, 'recompute_plus_one_s': t_re1, 'checkpoint_save_s': t_save,
                              'restore_load_plus_one_s': t_restore, 'checkpoint_bytes': nbytes})
                f.unlink()
    record('prefix-benchmark', {'device': device, 'definition': 'recompute_plus_one_s = prefill of L prefix tokens + one decode forward; restore_load_plus_one_s = safetensors load to device + DynamicCache rebuild + one decode forward at position L; checkpoint_save_s = device->host copy + safetensors write + sync', 'rows': bench})
    for p in procs:
        if p.poll() is None: p.kill()
    return json.dumps(records)  # plain JSON text: no torch objects cross the boundary


@app.function(gpu=['L4', 'A10G', 'T4'], timeout=3600, cpu=4, memory=16384)
def validate_gpu(n, n_overhead, prefix_lengths, prefix_reps, prompt_spec='', warm=False):
    """First available of L4/A10G/T4 (L4 capacity was queued >10 min on 2026-11-26); the GPU used is recorded."""
    return _remote(n, n_overhead, prefix_lengths, prefix_reps, 'cuda', prompt_spec, warm)


@app.function(gpu='T4', timeout=3600, cpu=4, memory=16384)
def validate_t4(n, n_overhead, prefix_lengths, prefix_reps, prompt_spec='', warm=False):
    return _remote(n, n_overhead, prefix_lengths, prefix_reps, 'cuda', prompt_spec, warm)


@app.function(gpu='A10G', timeout=3600, cpu=4, memory=16384)
def validate_a10(n, n_overhead, prefix_lengths, prefix_reps, prompt_spec='', warm=False):
    """Pinned A10G: cross-run comparisons must not mix GPU types (2026-11-27: an unpinned 4096 run landed on a T4)."""
    return _remote(n, n_overhead, prefix_lengths, prefix_reps, 'cuda', prompt_spec, warm)


@app.function(cpu=4, memory=8192, timeout=3600)
def validate_cpu(n, n_overhead, prefix_lengths, prefix_reps, prompt_spec=''):
    return _remote(n, n_overhead, prefix_lengths, prefix_reps, 'cpu', prompt_spec)


@app.local_entrypoint()
def main(n: int = 10, gpu: str = 'GPU', n_overhead: int = 20, prefix: str = '16,64,256,1024,2048', reps: int = 10, label: str = '', prompt_spec: str = '', warm: bool = False):
    import subprocess
    if _sha(COORD) != COORD_SHA: raise SystemExit('local coordinator artifact mismatch')
    ft = subprocess.check_output(['git', '-C', str(ROOT), 'rev-parse', 'HEAD'], text=True).strip()
    dirty = subprocess.check_output(['git', '-C', str(ROOT), 'status', '--porcelain', '--', 'experiments/modal_gpu', 'experiments/aws_k8s/guest'], text=True).strip()
    ts = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%MZ')
    out = ROOT / 'results' / ('%s-modal-%s%s' % (ts, gpu.lower(), '-' + label if label else '')); out.mkdir(parents=False, exist_ok=False)
    (out / 'raw').mkdir(); (out / 'evidence').mkdir()
    lengths = [int(x) for x in prefix.split(',') if x]
    manifest = {'schema': 'ft-llm/modal-gpu-manifest/v1', 'created_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
                'platform': 'Modal single container, %s; no Kubernetes; fault = SIGKILL of worker process' % gpu,
                'commits': {'repo': ft, 'coordinator': {'upstream': '647ca7cacd74de4fcc94b4717b72161de0f683b9', 'patch_sha256': hashlib.sha256((ROOT / 'coordinator/llm-d-router-recovery.patch').read_bytes()).hexdigest()}, 'pinning': 'unpinned (uncommitted changes in harness/guest)' if dirty else 'pinned'},
                'coordinator_sha256': COORD_SHA, 'params': {'n': n, 'n_overhead': n_overhead, 'prefix_lengths': lengths, 'reps': reps, 'gpu': gpu, 'prompt_spec': prompt_spec or 'client-reference.json', 'warm_standby': warm},
                'authority': os.environ.get('AUTHORITY', 'operator-initiated run')}
    (out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    fn = {'GPU': validate_gpu, 'T4': validate_t4, 'A10': validate_a10, 'CPU': validate_cpu}[gpu.upper()]
    t0 = datetime.datetime.now(datetime.timezone.utc)
    try:
        recs = json.loads(fn.remote(n, n_overhead, lengths, reps, prompt_spec) if fn is validate_cpu else fn.remote(n, n_overhead, lengths, reps, prompt_spec, warm))
    except Exception as e:
        (out / 'raw/remote-error.txt').write_text('%s: %s\n' % (type(e).__name__, e)); raise
    t1 = datetime.datetime.now(datetime.timezone.utc)
    for k, v in recs.items():
        (out / 'raw' / (k + '.json')).write_text(json.dumps(v) + '\n')
    (out / 'raw/wallclock.json').write_text(json.dumps({'start_utc': t0.isoformat(), 'end_utc': t1.isoformat(), 'seconds': (t1 - t0).total_seconds()}) + '\n')
    rows = recs.get('trial-rows', [])
    print(json.dumps({'out': str(out), 'trials': len(rows), 'passed': sum(r['pass'] for r in rows), 'seconds': (t1 - t0).total_seconds()}))
