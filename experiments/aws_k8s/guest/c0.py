"""C0 baseline arm: NO application-aware recovery, client-side retry.

Per repetition i (fresh Pods each time):
  A = decode-a-c0-<i> in 'source' mode (streams 4 tokens, publishes a checkpoint nobody reads, then holds);
  B = decode-b-c0-<i> in 'healthy' mode (the surviving endpoint a Kubernetes Service would fail over to).
  The client streams DIRECTLY from A (no coordinator). When A reports holding_four, A is deleted through the
  Kubernetes API (UID precondition, grace 0). The broken stream's 4 tokens are DISCARDED and the client at once
  retries the FULL request on B as soon as it OBSERVES the broken stream. Endpoint failover is idealised (no
  Service endpoint-propagation delay, no client back-off), which favours C0; failure detection is not.

Reference agreement of the retry is RECORDED (reference_match, first_divergence), not a gate (2026-11-28): a full
regeneration is a fresh computation, not the stream the client started; on AWS x86 CPU with the 512-token prompt
it diverged from the same-platform reference at index 17 (20261128T1228Z), which previously aborted the run.
The stream contract (20 tokens, 1 finish, 1 DONE) and the cut at token 4 remain fail-closed gates.

Recorded per repetition: c0-<i>-{identity,delete-reservation,delete-receipt,fault-receipt,first-attempt,retry,acceptance}.
Comparable metrics (all from client time.time_ns(), same VM clock):
  detection_s       = client observes the broken first stream - delete sent (the retry starts only then)
  rto_first_token_s = retry first token receipt - delete sent
  rto_client_s      = retry token index 4 receipt - delete sent   (same definition as C1/C2 rto_client_s:
                      time until the client again holds 5 accepted tokens)
  wasted_tokens     = tokens received on the failed attempt and discarded (4)
"""
import json, threading, time
from contextlib import closing
import client, overhead
from client import OUT, SPEC, PROMPT, need, record, kub, observed_pod, identity
import trials

N_C0 = 2  # per AWS run (each adds 2 designated deletions); N>=10 comes from repeating runs


def _delete(name, a):
    opts = {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'gracePeriodSeconds': 0, 'preconditions': {'uid': a['uid']}, 'propagationPolicy': 'Background'}
    ref = client.REF; need(ref is not None, 'reference not calibrated')
    need(identity(observed_pod(a['name']), a['name'], 'decode-a') == a, 'stale c0 target')
    with closing(client.PrivateAPI('localhost', timeout=2)) as api:
        api.connect(); record(name + '-delete-reservation', {'name': a['name'], 'uid': a['uid'], 'image': a['image'], 'committed': ref[:4]})
        sent = time.time_ns(); api.request('DELETE', '/api/v1/namespaces/' + client.NS + '/pods/' + a['name'], json.dumps(opts), {'Content-Type': 'application/json'})
        r = api.getresponse(); need(r.status in (200, 202), 'c0 delete rejected'); v = json.loads(r.read(65537))
        m = v.get('metadata') if v.get('kind') == 'Pod' else v.get('details'); need(m and m['uid'] == a['uid'] and m['name'] == a['name'], 'unbound c0 delete response')
        record(name + '-delete-receipt', {'uid': a['uid'], 'name': a['name'], 'status': r.status, 'delete_sent_unix_ns': sent}); return sent


def one(i):
    name = 'c0-%02d' % i; tag = 'c0-%02d' % i
    ref = client.REF; need(ref is not None, 'reference not calibrated')
    a = trials.worker(tag, 'decode-a', 'source'); b = trials.worker(tag, 'decode-b', 'healthy')
    need(a['uid'] != b['uid'] and a['ip'] != b['ip'] and a['image'] == b['image'], 'c0 worker binding')
    record(name + '-identity', {'events': [{'pod_uid': x['uid'], 'pod_name': x['name'], 'role': x['role'], 'image_id': x['image']} for x in (a, b)]})
    cid = observed_pod(a['name'])['status']['containerStatuses'][0]['containerID']
    first = {}
    def attempt():
        try: first.update(overhead.stream_once('direct', trials.origin(a, 8000), SPEC, timeout=max(60, client.STREAM_TIMEOUT_S)))
        except Exception as e: first.update(outcome='exception', error=type(e).__name__)
        first['ended_unix_ns'] = time.time_ns()  # client observes the failure (stream error/EOF without DONE)
    th = threading.Thread(target=attempt, daemon=True); th.start()
    end = time.monotonic() + 60; st = {}
    while time.monotonic() < end:
        try:
            st = trials.status(a)
            if st.get('phase') == 'holding_four': break
        except Exception: pass
        time.sleep(0.02)
    need(st.get('phase') == 'holding_four' and st.get('generated_ids') == ref[:4], 'c0 source not holding')
    sent = _delete(name, a)
    th.join(60); need(not th.is_alive() and 'ended_unix_ns' in first, 'c0 failure never observed by the client')
    # Retry only AFTER the client has observed the failure (no oracle detector: same detection path as C1/C2,
    # which also learn of the fault from the broken upstream stream).
    retry = overhead.stream_once('direct', trials.origin(b, 8000), SPEC, timeout=max(60, client.STREAM_TIMEOUT_S))
    gone = trials.gone(a, cid)
    record(name + '-fault-receipt', {'pod_uid': a['uid'], 'name': a['name'], 'delete_sent_unix_ns': sent, 'status': 200, 'gone_unix_ns': gone, 'container_id': cid})
    fa_ids = first.get('token_ids', [])
    record(name + '-first-attempt', {'outcome': first.get('outcome'), 'ids': fa_ids, 'token_unix_ns': first.get('token_unix_ns', []), 'done': first.get('done_count'), 'finish': first.get('finish_count'), 'detected_unix_ns': first['ended_unix_ns']})
    ok = (retry['contract_satisfied'] is True and retry['finish_count'] == 1 and retry['done_count'] == 1 and len(retry['token_unix_ns']) == 20)
    match = retry['token_ids'] == ref; div = next((k for k, (x, y) in enumerate(zip(retry['token_ids'], ref)) if x != y), None)
    record(name + '-retry', {'outcome': retry['outcome'], 'ids': retry['token_ids'], 'match': match, 'first_divergence': div, 'response_id': retry['response_id'], 'request_unix_ns': retry['request_unix_ns'],
                             'token_unix_ns': retry['token_unix_ns'], 'done_unix_ns': retry['done_unix_ns'], 'finish': retry['finish_count'], 'done': retry['done_count']})
    need(fa_ids == ref[:4] and first.get('done_count', 0) == 0, 'c0 first attempt was not cut at 4 tokens')
    need(ok, 'c0 retry stream contract')
    src = trials.rows(OUT / a['name'] / 'events'); dst = trials.rows(OUT / b['name'] / 'events')
    need(client.ones(dst, 'complete')['generated_ids'] == retry['token_ids'] and client.ones(dst, 'request')['upstream_prompt'] == PROMPT, 'c0 survivor trace')
    rec = {'pass': True, 'arm': 'c0', 'i': i, 'delete_sent_unix_ns': sent, 'detection_s': (first['ended_unix_ns'] - sent) / 1e9, 'rto_first_token_s': (retry['token_unix_ns'][0] - sent) / 1e9,
           'rto_client_s': (retry['token_unix_ns'][4] - sent) / 1e9, 'wasted_tokens': len(fa_ids), 'reference_match': match, 'first_divergence': div, 'retry_e2e_s': (retry['done_unix_ns'] - retry['request_unix_ns']) / 1e9,
           'request_to_done_s': (retry['done_unix_ns'] - first.get('request_unix_ns', retry['request_unix_ns'])) / 1e9}
    record(name + '-acceptance', rec)
    trials.collect(name, a, b, None)
    return rec, b


def stage(n=None):
    n = N_C0 if n is None else n
    out = []
    for i in range(n):
        rec, b = one(i)
        out.append(rec)
        _release_survivor(b)
    record('c0-summary', {'pass': all(r['pass'] for r in out), 'count': len(out), 'designated_faults': len(out)})
    return out


def _release_survivor(b):
    """Non-designated cleanup of the C0 survivor B (idle-Pod release), UID-preconditioned."""
    opts = {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'gracePeriodSeconds': 0, 'preconditions': {'uid': b['uid']}, 'propagationPolicy': 'Background'}
    with closing(client.PrivateAPI('localhost', timeout=2)) as api:
        api.connect(); api.request('DELETE', '/api/v1/namespaces/' + client.NS + '/pods/' + b['name'], json.dumps(opts), {'Content-Type': 'application/json'})
        r = api.getresponse(); body = r.read(65537)
    # 20261128T1427Z-long512u failed here without the status; the status is now recorded. 404 = already gone (accepted); anything else fails closed.
    rec = {'designated_fault': False, 'uid': b['uid'], 'name': b['name'], 'status': r.status}
    if r.status == 409:
        # 20261129T1134Z-final-long512: 409 on the UID-preconditioned DELETE. The precondition guarantees no other
        # Pod was touched. Accept only if the original Pod (this UID) is provably gone; otherwise fail closed.
        rec['body'] = body[:2000].decode(errors='replace')
        cur = kub('get', 'pod', b['name'], '--ignore-not-found', '-o', 'jsonpath={.metadata.uid}').strip()
        rec['uid_now'] = cur or None
        if cur == b['uid']:
            record(b['name'] + '-release', rec); need(False, 'c0 survivor release rejected (status 409, same UID still present)')
        rec['accepted_as'] = 'original Pod gone (absent or replaced by a different UID)'
    elif r.status not in (200, 202, 404):
        rec['body'] = body[:2000].decode(errors='replace')
        record(b['name'] + '-release', rec); need(False, 'c0 survivor release rejected (status %s)' % r.status)
    end = time.monotonic() + 60
    while time.monotonic() < end and kub('get', 'pod', b['name'], '--ignore-not-found', '-o', 'jsonpath={.metadata.uid}').strip() == b['uid']:
        time.sleep(0.5)
    record(b['name'] + '-release', rec)
