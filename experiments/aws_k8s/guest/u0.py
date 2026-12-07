"""U0 baseline arm: STOCK upstream llm-d coordinator (llm-d-router 647ca7ca, no recovery code) + client retry.

Answers "what does unmodified llm-d do when the serving decode Pod is deleted mid-stream?" with the SAME
workers, model, prompt, fault and clock as C0/C1/C2. Per repetition i (fresh Pods each time):
  A = decode-a-u0-<i> ('source' mode: streams 4 tokens, then holds so the fault lands at token 4)
  B = decode-b-u0-<i> ('healthy' mode)
  coordinator-u0-<i>-a : stock coordinator, gateway -> A   (the Pod the scheduler picked)
  coordinator-u0-<i>-b : stock coordinator, gateway -> B   (models EPP re-routing the retry to a live Pod;
                         idealised: no endpoint-propagation delay, which favours U0)
The client streams through coordinator-a; A is deleted through the Kubernetes API at holding_four (UID
precondition, grace 0). Recorded: what the stock coordinator delivers to the client (outcome, tokens,
finish/DONE counts, HTTP status) and when the client observes the failure. The client then retries the FULL
request through coordinator-b once it has observed the failure (no oracle). Same metric definitions as C0.
Reference agreement of the retry is RECORDED (reference_match, first_divergence), not used as a gate: a full
regeneration is a fresh computation and is not the stream the client started (see c0.py).
"""
import json, threading, time
from contextlib import closing
import client, overhead
from client import OUT, SPEC, PROMPT, need, record, observed_pod, identity
import trials, c0

N_U0 = 2  # per AWS run (each adds 1 designated deletion)
UPSTREAM_COMMIT = '647ca7cacd74de4fcc94b4717b72161de0f683b9'


def one(i):
    name = 'u0-%02d' % i; tag = 'u0-%02d' % i
    ref = client.REF; need(ref is not None, 'reference not calibrated')
    a = trials.worker(tag, 'decode-a', 'source'); b = trials.worker(tag, 'decode-b', 'healthy')
    need(a['uid'] != b['uid'] and a['ip'] != b['ip'] and a['image'] == b['image'], 'u0 worker binding')
    oa, _ = trials.coordinator(tag + '-a', a, b, audit=False, stock=True)   # gateway -> A
    ob, _ = trials.coordinator(tag + '-b', b, a, audit=False, stock=True)   # gateway -> B
    record(name + '-identity', {'events': [{'pod_uid': x['uid'], 'pod_name': x['name'], 'role': x['role'], 'image_id': x['image']} for x in (a, b)],
                                'coordinator': 'stock llm-d-router ' + UPSTREAM_COMMIT, 'coordinator_sha256': trials.UPSTREAM_SHA})
    cid = observed_pod(a['name'])['status']['containerStatuses'][0]['containerID']
    first = {}
    def attempt():
        try: first.update(overhead.stream_once('direct', oa, SPEC, timeout=max(60, client.STREAM_TIMEOUT_S)))
        except Exception as e: first.update(outcome='exception', error=type(e).__name__, detail=str(e)[:300])
        first['ended_unix_ns'] = time.time_ns()
    th = threading.Thread(target=attempt, daemon=True); th.start()
    end = time.monotonic() + max(60, client.STREAM_TIMEOUT_S); st = {}
    while time.monotonic() < end:
        try:
            st = trials.status(a)
            if st.get('phase') == 'holding_four': break
        except Exception: pass
        time.sleep(0.02)
    need(st.get('phase') == 'holding_four' and st.get('generated_ids') == ref[:4], 'u0 source not holding')
    sent = c0._delete(name, a)
    th.join(max(60, client.STREAM_TIMEOUT_S)); need(not th.is_alive() and 'ended_unix_ns' in first, 'u0 failure never observed by the client')
    retry = overhead.stream_once('direct', ob, SPEC, timeout=max(60, client.STREAM_TIMEOUT_S))
    gone = trials.gone(a, cid)
    record(name + '-fault-receipt', {'pod_uid': a['uid'], 'name': a['name'], 'delete_sent_unix_ns': sent, 'status': 200, 'gone_unix_ns': gone, 'container_id': cid})
    fa_ids = first.get('token_ids', [])
    record(name + '-first-attempt', {'outcome': first.get('outcome'), 'error': first.get('error'), 'detail': first.get('detail'), 'ids': fa_ids,
                                     'token_unix_ns': first.get('token_unix_ns', []), 'done': first.get('done_count'), 'finish': first.get('finish_count'),
                                     'detected_unix_ns': first['ended_unix_ns']})
    contract = retry['contract_satisfied'] is True and retry['finish_count'] == 1 and retry['done_count'] == 1 and len(retry['token_unix_ns']) == 20
    match = retry['token_ids'] == ref; div = next((k for k, (x, y) in enumerate(zip(retry['token_ids'], ref)) if x != y), None)
    record(name + '-retry', {'outcome': retry['outcome'], 'ids': retry['token_ids'], 'match': match, 'first_divergence': div, 'response_id': retry['response_id'],
                             'request_unix_ns': retry['request_unix_ns'], 'token_unix_ns': retry['token_unix_ns'], 'done_unix_ns': retry['done_unix_ns'],
                             'finish': retry['finish_count'], 'done': retry['done_count']})
    need(fa_ids == ref[:4] and first.get('done_count', 0) == 0, 'u0 first attempt was not cut at 4 tokens')
    need(contract, 'u0 retry stream contract')
    rec = {'pass': True, 'arm': 'u0', 'i': i, 'delete_sent_unix_ns': sent, 'client_outcome': first.get('outcome'), 'client_error': first.get('error'),
           'delivered_tokens_before_failure': len(fa_ids), 'finish_on_failed_stream': first.get('finish_count'), 'done_on_failed_stream': first.get('done_count'),
           'detection_s': (first['ended_unix_ns'] - sent) / 1e9, 'rto_first_token_s': (retry['token_unix_ns'][0] - sent) / 1e9,
           'rto_client_s': (retry['token_unix_ns'][4] - sent) / 1e9, 'wasted_tokens': len(fa_ids), 'reference_match': match, 'first_divergence': div,
           'retry_e2e_s': (retry['done_unix_ns'] - retry['request_unix_ns']) / 1e9}
    record(name + '-acceptance', rec)
    trials.collect(name, a, b, None)
    return rec, b


def stage(n=None):
    n = N_U0 if n is None else n
    out = []
    for i in range(n):
        rec, b = one(i)
        out.append(rec)
        c0._release_survivor(b)
    record('u0-summary', {'pass': all(r['pass'] for r in out), 'count': len(out), 'designated_faults': len(out),
                          'reference_match': sum(r['reference_match'] for r in out)})
    return out
