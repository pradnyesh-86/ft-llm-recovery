#!/usr/bin/env python3
"""Summarise every experiment run under results/ from the raw per-trial files (stdlib only).

    python3 experiments/analysis/summarize.py [--results results] [--out results/summary]

For each run it reports, per condition: trials, exact trials (identical tokens, one finish, one [DONE]) and the
recovery time as median (min-max). It also reports healthy-path time-to-first-token overhead of the coordinator vs a
direct connection (mean difference, Welch 95% CI). Writes summary.md and summary.json. Exit 1 if any trial is not exact.

Recovery-time definitions
  pause      (GKE vLLM systems) first inter-chunk interval > 100 ms whose later chunk arrived after the fault
  retry      (U0/C0 client retry) fault to the first token of the client's new request
  client RTO (reference worker: GKE KV, AWS, Modal) fault to the first post-recovery token at the client
  rto        (Modal vLLM comparison) end of the largest post-fault inter-chunk gap
"""
import argparse, glob, json, math, os, re, statistics as st, sys

GAP_S = 0.1


def load(path):
    with open(path) as f:
        return json.load(f)


def summ(xs):
    xs = [x for x in xs if x is not None]
    return {'n': len(xs), 'median': st.median(xs) if xs else None, 'min': min(xs) if xs else None, 'max': max(xs) if xs else None}


def tcrit(df):
    for d, t in [(1, 12.706), (2, 4.303), (3, 3.182), (4, 2.776), (5, 2.571), (6, 2.447), (7, 2.365), (8, 2.306), (9, 2.262),
                 (10, 2.228), (12, 2.179), (15, 2.131), (20, 2.086), (25, 2.060), (30, 2.042), (40, 2.021), (60, 2.000)]:
        if df <= d:
            return t
    return 1.960


def welch(md, sd, nd, mc, sc, nc):
    """Overhead of coordinator vs direct in % of the direct mean, with a Welch 95% CI."""
    vd, vc = sd ** 2 / nd, sc ** 2 / nc
    se = math.sqrt(vd + vc)
    df = (vd + vc) ** 2 / (vd ** 2 / (nd - 1) + vc ** 2 / (nc - 1)) if se else 1e9
    d, t = mc - md, tcrit(df)
    return {'pct': 100 * d / md, 'lo': 100 * (d - t * se) / md, 'hi': 100 * (d + t * se) / md, 'ms': 1000 * d, 'direct_ms': 1000 * md}


def welch_rows(rows, path):
    by = {}
    for r in rows:
        by.setdefault(r['path'], []).append(r['ttft_s'])
    a, b = by.get('direct'), by.get(path)
    if not a or not b or len(a) < 2 or len(b) < 2:
        return None
    return welch(st.mean(a), st.stdev(a), len(a), st.mean(b), st.stdev(b), len(b))


def pauses(t):
    f = t['fault']['killed_unix_ns'] if t.get('fault', {}).get('mode') == 'kill' and t['fault'].get('killed_unix_ns') else t['delete_sent_unix_ns']
    ch = t['chunk_unix_ns']
    return [(b - a) / 1e9 for a, b in zip(ch, ch[1:]) if b > f and (b - a) / 1e9 > GAP_S]


def exact_ref(r):
    return bool(r.get('pass') and r.get('match') and r.get('finish') == 1 and r.get('done') == 1)


def row(cond, trials, exact, metric, values):
    return {'condition': cond, 'trials': trials, 'exact': exact, 'metric': metric, **summ(values)}


# ------------------------------------------------------------------ one function per run type
def gke_compare(run_dir, run):
    d = os.path.join(run_dir, 'raw', run)
    groups = {}
    for f in sorted(glob.glob(os.path.join(d, '*-trial-[0-9][0-9].json'))):
        groups.setdefault(re.sub(r'-trial-[0-9]{2}\.json$', '', os.path.basename(f)), []).append(load(f))
    rows = []
    for prefix, ts in sorted(groups.items()):
        ex = sum(1 for t in ts if t.get('exact') and t.get('contract'))
        if prefix.startswith(('dynamo', 'ftllm')):
            rows.append(row(prefix, len(ts), ex, 'pause', [p[0] for p in map(pauses, ts) if p]))
        else:
            rows.append(row(prefix, len(ts), ex, 'retry', [t.get('rto_first_token_s') for t in ts]))
    return rows, []


def gke_kv(run_dir, run):
    rows, overhead = [], []
    for d in sorted(glob.glob(os.path.join(run_dir, 'raw', run, '*', 'trial-rows.json'))):
        prompt = os.path.basename(os.path.dirname(d))
        trs = load(d)
        keys = sorted({(r['arm'], r.get('fault'), r.get('dest')) for r in trs}, key=lambda k: tuple(str(x) for x in k))
        for arm, fault, dest in keys:
            sel = [r for r in trs if (r['arm'], r.get('fault'), r.get('dest')) == (arm, fault, dest)]
            cond = '/'.join(x for x in (prompt, arm, fault, dest) if x)
            metric, vals = ('ttft', [r['ttft_s'] for r in sel]) if arm == 'healthy' else ('client RTO', [r.get('rto_client_s') for r in sel])
            rows.append(row(cond, len(sel), sum(map(exact_ref, sel)), metric, vals))
        hp = os.path.join(os.path.dirname(d), 'healthy-path-observation.json')
        if os.path.exists(hp):
            h = load(hp)['rows']
            overhead += [{'condition': prompt + ' audit on', **(welch_rows(h, 'coordinator') or {})},
                         {'condition': prompt + ' audit off', **(welch_rows(h, 'coordinator_noaudit') or {})}]
    return rows, overhead


def aws(run_dir, run):
    m = load(os.path.join(run_dir, 'evidence', 'metrics', 'metrics.json'))
    rows = []
    for arm, a in sorted(m['arms'].items()):
        c = a['correctness']
        rto = (a.get('rto') or {}).get('rto_client_s')
        rows.append({'condition': arm, 'trials': c.get('n', 1), 'exact': c.get('n', 1) if c.get('pass') else 0,
                     'metric': 'client RTO' if rto is not None else '-', 'n': 1 if rto is not None else 0,
                     'median': rto, 'min': rto, 'max': rto})
    overhead = []
    tt = (m.get('overhead') or {}).get('metrics', {}).get('ttft_s', {})
    dr = tt.get('direct')
    for path, label in (('coordinator', 'audit on'), ('coordinator_noaudit', 'audit off')):
        if dr and tt.get(path):
            b = tt[path]
            overhead.append({'condition': label, **welch(dr['mean'], dr['stdev'], dr['n'], b['mean'], b['stdev'], b['n'])})
    return rows, overhead


def modal_gpu(run_dir, run):
    d = os.path.join(run_dir, 'raw')
    trs = [r.get('row', r) for r in (load(f) for f in sorted(glob.glob(os.path.join(d, 'trial-*-[0-9][0-9].json'))))]
    rows = []
    for arm in sorted({r['arm'] for r in trs}):
        sel = [r for r in trs if r['arm'] == arm]
        metric, vals = ('ttft', [r.get('ttft_s') for r in sel]) if arm == 'healthy' else ('client RTO', [r.get('rto_client_s') for r in sel])
        rows.append(row(arm, len(sel), sum(map(exact_ref, sel)), metric, vals))
    overhead = []
    hp = os.path.join(d, 'healthy-path-observation.json')
    if os.path.exists(hp):
        h = load(hp)['rows']
        overhead = [{'condition': 'audit on', **(welch_rows(h, 'coordinator') or {})},
                    {'condition': 'audit off', **(welch_rows(h, 'coordinator_noaudit') or {})}]
    return rows, overhead


def modal_dynamo(run_dir, run):
    rows = []
    for f in sorted(glob.glob(os.path.join(run_dir, 'raw', '*-rows.json'))):
        if os.path.basename(f) == 'trial-rows.json':
            continue
        trs = load(f)
        rows.append(row(os.path.basename(f)[:-len('-rows.json')] + ' kill', len(trs),
                        sum(1 for t in trs if t.get('exact') and t.get('contract')), 'rto', [t.get('rto_s') for t in trs]))
    return rows, []


def classify(run_dir, run):
    if os.path.exists(os.path.join(run_dir, 'evidence', 'metrics', 'metrics.json')):
        return 'aws', aws
    if glob.glob(os.path.join(run_dir, 'raw', run, '*', 'trial-rows.json')):
        return 'gke-kv', gke_kv
    if glob.glob(os.path.join(run_dir, 'raw', run, '*-trial-[0-9][0-9].json')):
        return 'gke-compare', gke_compare
    if os.path.exists(os.path.join(run_dir, 'raw', 'dynamo-rows.json')) or os.path.exists(os.path.join(run_dir, 'raw', 'ftllm-rows.json')):
        return 'modal-dynamo', modal_dynamo
    if glob.glob(os.path.join(run_dir, 'raw', 'trial-*-[0-9][0-9].json')):
        return 'modal-gpu', modal_gpu
    return None, None


def fmt(x, nd=3):
    return '-' if x is None else ('%.*f' % (nd, x))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--results', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'results'))
    ap.add_argument('--out', default=None, help='directory for summary.md and summary.json (default: <results>/summary)')
    a = ap.parse_args()
    R = os.path.abspath(a.results)
    out = a.out or os.path.join(R, 'summary')
    runs, md = [], ['# Run summary', '']
    for run in sorted(os.listdir(R)) if os.path.isdir(R) else []:
        rd = os.path.join(R, run)
        if not os.path.isdir(rd) or run == os.path.basename(out):
            continue
        kind, fn = classify(rd, run)
        if not fn:
            continue
        try:
            rows, overhead = fn(rd, run)
        except (KeyError, ValueError, TypeError, OSError) as e:
            runs.append({'run': run, 'kind': kind, 'error': '%s: %s' % (type(e).__name__, e)})
            md += ['## %s (%s)' % (run, kind), '', 'Could not summarise: %s: %s' % (type(e).__name__, e), '']
            continue
        runs.append({'run': run, 'kind': kind, 'conditions': rows, 'ttft_overhead': overhead})
        md += ['## %s (%s)' % (run, kind), '', '| Condition | Trials | Exact | Metric | Median s | Min–max s |', '|---|---|---|---|---|---|']
        md += ['| %s | %d | %d | %s | %s | %s–%s |' % (r['condition'], r['trials'], r['exact'], r['metric'], fmt(r['median']), fmt(r['min']), fmt(r['max'])) for r in rows]
        if overhead:
            md += ['', '| TTFT overhead | % (95% CI) | ms |', '|---|---|---|']
            md += ['| %s | %s [%s, %s] | %s |' % (o['condition'], fmt(o.get('pct'), 1), fmt(o.get('lo'), 1), fmt(o.get('hi'), 1), fmt(o.get('ms'), 1)) for o in overhead]
        md.append('')
    if not runs:
        print('no runs found under %s (run an experiment first, e.g. ./run.sh gke)' % R)
        return 0
    trials = sum(r['trials'] for x in runs for r in x.get('conditions', []))
    exact = sum(r['exact'] for x in runs for r in x.get('conditions', []))
    md[1:1] = ['%d runs, %d trials, %d exact.' % (len(runs), trials, exact), '']
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, 'summary.json'), 'w') as f:
        json.dump(runs, f, indent=1)
    with open(os.path.join(out, 'summary.md'), 'w') as f:
        f.write('\n'.join(md) + '\n')
    print('\n'.join(md))
    print('wrote %s' % os.path.join(out, 'summary.md'))
    return 0 if exact == trials and not any('error' in x for x in runs) else 1


if __name__ == '__main__':
    sys.exit(main())
