#!/usr/bin/env python3
"""Offline metrics computer for the AWS Kubernetes experiment (stdlib only, python3.9).

Input : JSONL of guest FTK8S_DATA records, one {"<name>": {...}} object per line (the host's raw/guest-data.jsonl).
        A leading 'FTK8S_DATA:' prefix on a line is tolerated.
Output: <out-dir>/metrics.json and <out-dir>/summary.md

    python3 metrics.py --guest-data raw/guest-data.jsonl --out-dir out/

Fails loudly (exit 2, nothing written) on malformed lines, conflicting duplicate records, missing required
records, an evidence-digest mismatch, or internally inconsistent timestamps. Targets are never 'met' without data.
Clock assumption: every timestamp (coordinator audit time_unix_nano, worker time_unix_ns, client time.time_ns())
is CLOCK_REALTIME of the same single VM.
"""
import argparse, hashlib, json, math, pathlib, statistics, sys

RTO_TARGET_S = 15.0
OVERHEAD_TARGET_PCT = 5.0
BASELINE_RTO_S = 60.0           # spec's approximate baseline; reported, never used for pass/fail
MIN_OVERHEAD_N = 5
ARMS = ('healthy', 'recompute', 'restore')
RECOVERY = ('recompute', 'restore')
CLOCK = ('single VM: coordinator audit time_unix_nano, worker time_unix_ns and client time.time_ns() '
         'are all CLOCK_REALTIME of one node (no cross-host skew)')


class MetricsError(Exception):
    def __init__(self, problems):
        self.problems = [problems] if isinstance(problems, str) else list(problems)
        super().__init__('; '.join(self.problems))


def _unique(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError('duplicate JSON key ' + repr(k))
        d[k] = v
    return d


def _nonfinite(x):
    raise ValueError('non-finite number ' + x)


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest_of_records(records):
    """Must equal the guest's client.evidence_digest(): sha256 over, for each record sorted by name,
    name + LF + canonical-JSON + LF.  n = records, bytes = total hashed bytes."""
    h = hashlib.sha256(); total = 0
    for name in sorted(records):
        b = (name + '\n' + canonical(records[name]) + '\n').encode()
        h.update(b); total += len(b)
    return {'sha256': h.hexdigest(), 'bytes': total, 'n': len(records)}


def load_records(path, reject_identical_duplicates=False):
    problems, records, ident = [], {}, {}
    with open(path, encoding='utf-8') as f:
        for no, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            if line.startswith('FTK8S_DATA:'):
                line = line[len('FTK8S_DATA:'):]
            try:
                r = json.loads(line, object_pairs_hook=_unique, parse_constant=_nonfinite)
            except (ValueError, RecursionError) as e:
                problems.append('line %d: invalid JSON (%s)' % (no, e)); continue
            if not (isinstance(r, dict) and len(r) == 1 and isinstance(next(iter(r.values())), dict)):
                problems.append('line %d: not a single {name: object} record' % no); continue
            name, data = next(iter(r.items()))
            if name in records:
                if canonical(records[name]) != canonical(data):
                    problems.append('line %d: CONFLICTING duplicate record %r' % (no, name))
                elif reject_identical_duplicates:
                    problems.append('line %d: duplicate record %r' % (no, name))
                else:
                    ident[name] = ident.get(name, 0) + 1
            else:
                records[name] = data
    if problems:
        raise MetricsError(problems)
    return records, {'identical_duplicates': ident, 'records': len(records)}


def percentile(values, p):
    """Linear interpolation between closest ranks (numpy 'linear' / Excel PERCENTILE.INC)."""
    v = sorted(values)
    if not v:
        raise ValueError('empty')
    k = (len(v) - 1) * p / 100.0; lo = math.floor(k); hi = math.ceil(k)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def stats(values):
    return {'n': len(values), 'mean': statistics.fmean(values), 'median': statistics.median(values),
            'p95': percentile(values, 95), 'min': min(values), 'max': max(values),
            'stdev': statistics.stdev(values) if len(values) >= 2 else None}


def _int(x):
    return type(x) is int


def _num(x):
    return type(x) in (int, float) and math.isfinite(x)


def _close(a, b):
    return abs(a - b) <= 1e-6 * max(1.0, abs(a), abs(b))


def require(records, names, allow_partial):
    missing = [n for n in names if n not in records]
    if missing and not allow_partial:
        raise MetricsError(['missing record %r' % n for n in missing])
    return missing


def correctness(arm, records, ref):
    acc, st = records.get(arm + '-acceptance'), records.get(arm + '-stream')
    if acc is None and st is None:
        return None
    ok_stream = bool(st) and st.get('match') is True and st.get('ids') == ref and st.get('finish') == 1 and st.get('done') == 1 and st.get('first_divergence') is None
    ok_acc = bool(acc) and acc.get('pass') is True and acc.get('reference_match') is True and acc.get('finish') == 1 and acc.get('done') == 1 and acc.get('tokens') == len(ref)
    return {'pass': bool(ok_stream and ok_acc), 'exact_token_match': bool(st) and st.get('ids') == ref, 'tokens': len(st['ids']) if st and isinstance(st.get('ids'), list) else None,
            'finish_count': st.get('finish') if st else None, 'done_count': st.get('done') if st else None,
            'first_divergence': st.get('first_divergence') if st else None, 'acceptance_record_pass': bool(acc and acc.get('pass') is True)}


def recovery_arm(arm, records, mi, allow_partial, problems):
    need = [arm + s for s in ('-fault-receipt', '-recovery-observation', '-token-times')]
    if require(records, need, allow_partial):
        return None
    fr, ro, tt = (records[n] for n in need); mia = (mi.get('arms') or {}).get(arm)
    if mia is None:
        problems.append('metrics-inputs has no arm %r' % arm); return None
    sent = fr.get('delete_sent_unix_ns'); first = ro.get('first_replacement_unix_ns'); times = tt.get('token_unix_ns')
    if not (_int(sent) and _int(first) and isinstance(times, list) and len(times) >= 5 and all(_int(t) for t in times)):
        problems.append('%s: malformed timestamps' % arm); return None
    if fr.get('pod_uid') != ro.get('old_uid') or fr.get('pod_uid') == ro.get('replacement_uid') or fr.get('delete_sent_unix_ns') != ro.get('delete_sent_unix_ns'):
        problems.append('%s: fault receipt / recovery observation disagree on uid or delete time' % arm)
    if fr.get('status') not in (200, 202):
        problems.append('%s: delete status %r' % (arm, fr.get('status')))
    if not (0 < sent < first and sent < times[4]):
        problems.append('%s: timestamps not ordered (delete %r, server %r, client %r)' % (arm, sent, first, times[4]))
    if any(b < a for a, b in zip(times, times[1:])):
        problems.append('%s: token timestamps not monotonic' % arm)
    for key, mine in (('delete_sent_unix_ns', sent), ('first_replacement_unix_ns', first), ('client_token4_unix_ns', times[4])):
        if mia.get(key) != mine:
            problems.append('%s: metrics-inputs.%s=%r conflicts with primary record %r' % (arm, key, mia.get(key), mine))
    if mia.get('replacement_uid') != ro.get('replacement_uid') or mia.get('old_uid') != ro.get('old_uid'):
        problems.append('%s: metrics-inputs uids conflict' % arm)
    if problems:
        return None
    srv = (first - sent) / 1e9; cli = (times[4] - sent) / 1e9; warn = []
    if cli < srv:
        warn.append('client receipt of token 4 precedes coordinator accept by %.6f s (same-clock assumption suspect)' % (srv - cli))
    out = {'rto_server_s': srv, 'rto_client_s': cli, 'delete_sent_unix_ns': sent, 'first_replacement_unix_ns': first, 'client_token4_unix_ns': times[4],
           'rto_definition': {'server': 'first coordinator-audit accepted event with pod_uid == replacement uid (time_unix_nano) - delete_sent_unix_ns',
                              'client': 'client wall-clock receipt of token index 4 (first replacement token) - delete_sent_unix_ns'},
           'old_uid': ro['old_uid'], 'replacement_uid': ro['replacement_uid'], 'attempt_failed_reason': ro.get('attempt_failed_reason'),
           'epoch_from': ro.get('epoch_from'), 'epoch_to': ro.get('epoch_to'), 'fence_count': ro.get('fence_count'),
           'accepted_initial': ro.get('accepted_initial'), 'accepted_replacement': ro.get('accepted_replacement'),
           'speedup_vs_baseline': BASELINE_RTO_S / srv if srv > 0 else None, 'baseline_rto_s': BASELINE_RTO_S, 'warnings': warn}
    out['kv'] = kv_cost(arm, mia.get('kv'), problems)
    return out


def kv_cost(arm, kv, problems):
    if not isinstance(kv, dict):
        problems.append('%s: metrics-inputs has no kv block' % arm); return None
    o = dict(kv)
    if arm == 'restore':
        need = ('checkpoint_bytes', 'published_unix_ns', 'imported_unix_ns', 'first_forward_unix_ns', 'retention_byte_seconds', 'restore_s')
        if not all(_num(kv.get(k)) for k in need) or kv['checkpoint_bytes'] <= 0:
            problems.append('restore: malformed kv block'); return None
        ret = (kv['imported_unix_ns'] - kv['published_unix_ns']) / 1e9; rs = (kv['first_forward_unix_ns'] - kv['imported_unix_ns']) / 1e9
        if ret <= 0 or rs <= 0 or not _close(kv['retention_byte_seconds'], kv['checkpoint_bytes'] * ret) or not _close(kv['restore_s'], rs):
            problems.append('restore: kv block inconsistent with its timestamps')
        o.update(retention_s=ret, restore_s=rs, retention_byte_seconds=kv['checkpoint_bytes'] * ret)
    else:
        need = ('checkpoint_bytes', 'retention_byte_seconds', 'recompute_s', 'dest_request_unix_ns', 'prefix_recomputed_unix_ns')
        if not all(_num(kv.get(k)) for k in need) or kv['checkpoint_bytes'] != 0 or kv['retention_byte_seconds'] != 0:
            problems.append('recompute: malformed kv block (checkpoint_bytes and retention must be 0)'); return None
        rc = (kv['prefix_recomputed_unix_ns'] - kv['dest_request_unix_ns']) / 1e9
        if rc <= 0 or not _close(kv['recompute_s'], rc):
            problems.append('recompute: kv block inconsistent with its timestamps')
        o.update(recompute_s=rc)
    return o


def overhead(records, allow_partial, problems):
    if require(records, ['healthy-path-observation'], allow_partial):
        return None
    obs = records['healthy-path-observation']; rows = obs.get('rows'); n_per = obs.get('n_per_path')
    if not isinstance(rows, list) or not _int(n_per):
        problems.append('healthy-path-observation malformed'); return None
    seen = set(); by = {'direct': [], 'coordinator': [], 'coordinator_noaudit': []}; all_match = True
    for r in rows:
        if not isinstance(r, dict) or r.get('path') not in by or not _int(r.get('i')) or type(r.get('match')) is not bool:
            problems.append('overhead row malformed: %r' % (r,)); continue
        key = (r['path'], r['i'])
        if key in seen:
            problems.append('duplicate overhead row %r' % (key,)); continue
        seen.add(key)
        if not r['match']:
            all_match = False; continue
        if not all(_num(r.get(k)) and r[k] > 0 for k in ('ttft_s', 'e2e_s', 'tokens_per_s')) or r['ttft_s'] > r['e2e_s']:
            problems.append('overhead row %r has invalid timings' % (key,)); continue
        by[r['path']].append(r)
    if problems:
        return None
    n_d, n_c, n_na = len(by['direct']), len(by['coordinator']), len(by['coordinator_noaudit'])
    sufficient = bool(obs.get('complete') is True and all_match and n_d == n_c == n_per and n_per >= MIN_OVERHEAD_N)
    sufficient_na = bool(sufficient and n_na == n_per)
    out = {'complete': obs.get('complete') is True, 'all_rows_match_reference': all_match, 'n_measured': {'direct': n_d, 'coordinator': n_c, 'coordinator_noaudit': n_na},
           'sufficient_noaudit': sufficient_na, 'overhead_pct_noaudit': {}, 'overhead_pct_noaudit_median': {},
           'sufficient': sufficient, 'method': 'mean-based; warm-up request per path discarded; alternating direct,coordinator; tokens_per_s = tokens/e2e_s',
           'metrics': {}, 'overhead_pct': {}, 'overhead_pct_median': {}}
    if not (n_d and n_c):
        return out
    for m in ('ttft_s', 'e2e_s', 'tokens_per_s'):
        d = stats([r[m] for r in by['direct']]); c = stats([r[m] for r in by['coordinator']]); out['metrics'][m] = {'direct': d, 'coordinator': c}
        sign = -1.0 if m == 'tokens_per_s' else 1.0   # throughput loss counts as positive overhead
        out['overhead_pct'][m] = sign * (c['mean'] - d['mean']) / d['mean'] * 100.0
        out['overhead_pct_median'][m] = sign * (c['median'] - d['median']) / d['median'] * 100.0
        if n_na:
            na = stats([r[m] for r in by['coordinator_noaudit']]); out['metrics'][m]['coordinator_noaudit'] = na
            out['overhead_pct_noaudit'][m] = sign * (na['mean'] - d['mean']) / d['mean'] * 100.0
            out['overhead_pct_noaudit_median'][m] = sign * (na['median'] - d['median']) / d['median'] * 100.0
    return out


def assess(rto, ov, arms_correct):
    states, why = [], []
    for arm in RECOVERY:
        a = rto.get(arm)
        if a is None:
            states.append('insufficient data'); why.append('%s: no data' % arm)
        elif not (arms_correct.get(arm) or {}).get('pass'):
            states.append('not met'); why.append('%s: correctness failed' % arm)
        else:
            bad = [k for k in ('rto_server_s', 'rto_client_s') if not a[k] < RTO_TARGET_S]
            states.append('not met' if bad else 'met')
            if bad:
                why.append('%s: %s >= %.0f s' % (arm, ','.join(bad), RTO_TARGET_S))
    status = 'not met' if 'not met' in states else 'insufficient data' if 'insufficient data' in states else 'met'
    t = {'rto': {'target': 'rto_server_s and rto_client_s < %.0f s in every recovery arm' % RTO_TARGET_S, 'threshold_s': RTO_TARGET_S, 'status': status, 'detail': why,
                 'note': 'one trial per arm (n=1); a point observation, not a distribution'}}
    if ov is None or not ov.get('sufficient'):
        s, w = 'insufficient data', ['overhead stage absent, incomplete, mismatching or n < %d per path' % MIN_OVERHEAD_N]
    else:
        over = [k for k, v in ov['overhead_pct'].items() if not v < OVERHEAD_TARGET_PCT]
        s, w = ('not met', ['%s overhead >= %.0f%%' % (','.join(over), OVERHEAD_TARGET_PCT)]) if over else ('met', [])
    t['overhead'] = {'target': 'mean overhead of coordinator vs direct < %.0f%% for ttft, e2e latency and tokens/s' % OVERHEAD_TARGET_PCT, 'threshold_pct': OVERHEAD_TARGET_PCT, 'status': s, 'detail': w,
                     'config': 'coordinator WITH --experimental-recompute-audit (per-event write+fsync evidence log)'}
    if ov is None or not ov.get('sufficient_noaudit'):
        s2, w2 = 'insufficient data', ['no complete coordinator_noaudit series (n < %d or absent)' % MIN_OVERHEAD_N]
    else:
        over = [k for k, v in ov['overhead_pct_noaudit'].items() if not v < OVERHEAD_TARGET_PCT]
        s2, w2 = ('not met', ['%s overhead >= %.0f%%' % (','.join(over), OVERHEAD_TARGET_PCT)]) if over else ('met', [])
    t['overhead_noaudit'] = {'target': 'mean overhead of coordinator (audit off) vs direct < %.0f%% for ttft, e2e latency and tokens/s' % OVERHEAD_TARGET_PCT,
                             'threshold_pct': OVERHEAD_TARGET_PCT, 'status': s2, 'detail': w2, 'config': 'same coordinator binary/config without the evidence audit log'}
    return t


def compute(records, allow_partial=False, info=None):
    if require(records, ['metrics-inputs'], False):
        raise MetricsError('missing record metrics-inputs')
    mi = records['metrics-inputs']; ref = mi.get('reference_ids'); problems = []
    if not (isinstance(ref, list) and len(ref) == 20 and all(_int(x) for x in ref)):
        raise MetricsError('metrics-inputs.reference_ids malformed')
    if hashlib.sha256(json.dumps(ref).encode()).hexdigest() != mi.get('reference_sha256'):
        raise MetricsError('reference_sha256 does not match reference_ids')
    if mi.get('complete') is not True and not allow_partial:
        problems.append('metrics-inputs.complete is not true (the guest run did not finish all stages)')
    calibration = None
    if require(records, ['reference-calibration'], allow_partial):
        calibration = {'checked': False, 'reason': 'reference-calibration missing'}
    else:
        cal = records['reference-calibration']
        if not (cal.get('pass') is True and cal.get('ids') == ref and cal.get('coordinator_ids') == ref and cal.get('sha256') == mi.get('reference_sha256')):
            problems.append('reference-calibration does not confirm reference_ids (pass, direct==coordinator==reference, sha256)')
        calibration = {'checked': True, 'source': 'same-platform calibration (direct == coordinator)', 'sha256': cal.get('sha256'),
                       'pinned_first_divergence': cal.get('pinned_first_divergence')}
    evidence = {'digest_checked': False}
    if require(records, ['evidence-digest'], allow_partial):
        evidence['reason'] = 'evidence-digest missing'
    else:
        want = records['evidence-digest']; got = digest_of_records({k: v for k, v in records.items() if k != 'evidence-digest'})
        if {k: want.get(k) for k in ('sha256', 'bytes', 'n')} != got:
            problems.append('evidence-digest mismatch: guest %r, host recomputed %r (records lost or altered)' % ({k: want.get(k) for k in ('sha256', 'bytes', 'n')}, got))
        evidence = {'digest_checked': True, 'sha256': got['sha256'], 'n': got['n'], 'bytes': got['bytes']}
    for arm in ARMS:
        require(records, [arm + s for s in ('-acceptance', '-stream', '-token-times')], allow_partial)
    corr = {arm: correctness(arm, records, ref) for arm in ARMS}
    rto = {arm: recovery_arm(arm, records, mi, allow_partial, problems) for arm in RECOVERY}
    ov = overhead(records, allow_partial, problems)
    if problems:
        raise MetricsError(problems)
    targets = assess(rto, ov, corr)
    arms = {'healthy': {'correctness': corr['healthy']}}
    for arm in RECOVERY:
        arms[arm] = {'correctness': corr[arm], 'rto': None if rto[arm] is None else {k: v for k, v in rto[arm].items() if k != 'kv'}, 'kv_cost': None if rto[arm] is None else rto[arm]['kv']}
    return {'schema': 'ft-llm-aws-k8s-metrics/1', 'run': {k: mi.get(k) for k in ('run_id', 'namespace', 'reference_sha256')}, 'clock_assumption': CLOCK,
            'guest_complete': mi.get('complete') is True, 'reference': calibration, 'evidence': evidence, 'records': info or {}, 'arms': arms, 'overhead': ov, 'targets': targets,
            'definitions': {'p95': 'linear interpolation between closest ranks', 'stdev': 'sample (n-1)', 'overhead_pct': 'latency: (coordinator-direct)/direct*100; throughput: (direct-coordinator)/direct*100'}}


def _f(x, nd=6):
    return 'n/a' if x is None else ('%.*f' % (nd, x))


def summary_md(m):
    L = ['# AWS Kubernetes experiment metrics', '', 'Run `%s`, namespace `%s`, reference sha256 `%s`.' % (m['run']['run_id'], m['run']['namespace'], m['run']['reference_sha256']),
         '', 'Clock: ' + m['clock_assumption'] + '.', '', 'Guest run complete: **%s**; evidence digest checked: **%s**.' % (m['guest_complete'], m['evidence']['digest_checked']), '',
         '## Targets', '', '| target | status | detail |', '|---|---|---|']
    for k in ('rto', 'overhead', 'overhead_noaudit'):
        t = m['targets'][k]; L.append('| %s | **%s** | %s |' % (t['target'], t['status'], '; '.join(t['detail']) or 'all arms/metrics within threshold'))
    L += ['', '## Correctness', '', '| arm | pass | exact 20-token match | finish | DONE | first divergence |', '|---|---|---|---|---|---|']
    for arm in ARMS:
        c = m['arms'][arm]['correctness']
        L.append('| %s | %s | %s | %s | %s | %s |' % ((arm, 'no data', '-', '-', '-', '-') if c is None else (arm, c['pass'], c['exact_token_match'], c['finish_count'], c['done_count'], c['first_divergence'])))
    L += ['', '## RTO (seconds; baseline ~%.0f s is the spec approximation, n=1 per arm)' % BASELINE_RTO_S, '', '| arm | rto_server_s | rto_client_s | speedup vs baseline | attempt_failed reason | epochs |', '|---|---|---|---|---|---|']
    for arm in RECOVERY:
        r = m['arms'][arm]['rto']
        L.append('| %s | %s | %s | %s | %s | %s->%s |' % ((arm, 'no data', 'no data', '-', '-', '-', '-') if r is None else (arm, _f(r['rto_server_s']), _f(r['rto_client_s']), _f(r['speedup_vs_baseline'], 2) + 'x', r['attempt_failed_reason'], r['epoch_from'], r['epoch_to'])))
    L += ['', '## KV cost', '', '| arm | checkpoint_bytes | retention_s | retention_byte_seconds | restore_s | recompute_s | recomputed_positions |', '|---|---|---|---|---|---|---|']
    for arm in RECOVERY:
        k = m['arms'][arm]['kv_cost']
        L.append('| %s | %s |' % (arm, 'no data' if k is None else ' | '.join([str(k['checkpoint_bytes']), _f(k.get('retention_s')), _f(k['retention_byte_seconds'], 3), _f(k.get('restore_s')), _f(k.get('recompute_s')), str(k.get('recomputed_positions'))])))
    ov = m['overhead']
    L += ['', '## Healthy-path overhead (coordinator vs direct, no faults)', '']
    if ov is None or not ov['metrics']:
        L.append('No overhead data.')
    else:
        L += ['n measured: direct %d, coordinator %d, coordinator_noaudit %d (sufficient: %s; noaudit sufficient: %s). Method: %s.' % (ov['n_measured']['direct'], ov['n_measured']['coordinator'], ov['n_measured'].get('coordinator_noaudit', 0), ov['sufficient'], ov.get('sufficient_noaudit'), ov['method']), '',
              '| metric | path | mean | median | p95 | min | max | stdev | n |', '|---|---|---|---|---|---|---|---|---|']
        for mt, v in ov['metrics'].items():
            for p in [x for x in ('direct', 'coordinator', 'coordinator_noaudit') if x in v]:
                s = v[p]; L.append('| %s | %s | %s | %s | %s | %s | %s | %s | %d |' % (mt, p, _f(s['mean']), _f(s['median']), _f(s['p95']), _f(s['min']), _f(s['max']), _f(s['stdev']), s['n']))
        L += ['', '| metric | overhead_pct audited (mean) | audited (median) | overhead_pct audit-off (mean) | audit-off (median) |', '|---|---|---|---|---|']
        na, nam = ov.get('overhead_pct_noaudit', {}), ov.get('overhead_pct_noaudit_median', {})
        for mt in ov['overhead_pct']:
            L.append('| %s | %s | %s | %s | %s |' % (mt, _f(ov['overhead_pct'][mt], 4), _f(ov['overhead_pct_median'][mt], 4), _f(na.get(mt), 4), _f(nam.get(mt), 4)))
    ws = [w for arm in RECOVERY if m['arms'][arm]['rto'] for w in m['arms'][arm]['rto']['warnings']]
    if ws:
        L += ['', '## Warnings', ''] + ['- ' + w for w in ws]
    return '\n'.join(L) + '\n'


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--guest-data', required=True, type=pathlib.Path); ap.add_argument('--out-dir', required=True, type=pathlib.Path)
    ap.add_argument('--allow-partial', action='store_true', help='tolerate missing records; affected targets become "insufficient data"')
    ap.add_argument('--reject-identical-duplicates', action='store_true', help='treat byte-identical repeated records as errors too')
    ap.add_argument('--force', action='store_true', help='overwrite existing outputs')
    ap.add_argument('--strict-targets', action='store_true', help='exit 3 unless every target is "met"')
    a = ap.parse_args(argv)
    try:
        records, info = load_records(a.guest_data, a.reject_identical_duplicates)
        m = compute(records, a.allow_partial, info)
        text = json.dumps(m, indent=2, allow_nan=False) + '\n'
    except (MetricsError, OSError, ValueError) as e:
        for p in (e.problems if isinstance(e, MetricsError) else [str(e)]):
            print('metrics: ERROR: ' + p, file=sys.stderr)
        return 2
    a.out_dir.mkdir(parents=True, exist_ok=True); mode = 'w' if a.force else 'x'
    try:
        with (a.out_dir / 'metrics.json').open(mode) as f: f.write(text)
        with (a.out_dir / 'summary.md').open(mode) as f: f.write(summary_md(m))
    except FileExistsError:
        print('metrics: ERROR: outputs exist (use --force)', file=sys.stderr); return 2
    print('wrote %s and %s; rto=%s overhead=%s' % (a.out_dir / 'metrics.json', a.out_dir / 'summary.md', m['targets']['rto']['status'], m['targets']['overhead']['status']))
    return 3 if a.strict_targets and any(t['status'] != 'met' for t in m['targets'].values()) else 0


if __name__ == '__main__':
    sys.exit(main())
