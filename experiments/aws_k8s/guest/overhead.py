"""Healthy-path overhead stage: direct-to-worker vs through-coordinator, no faults, no Pod deletion.

Pure logic (parsing, row building, ordering) lives here so it is testable offline with fakes.
"""
import json, re, socket, time, http.client
from kvprotect.engine_probe import _json
from kvprotect.real_recovery_smoke import HTTPTransport, observe_stream

N_MEASURED = 5
PAUSE_S = 0.5  # lets the single-inflight worker release its lock between requests (not measured)
PATHS = ('direct', 'coordinator', 'coordinator_noaudit')  # noaudit: same coordinator without the evidence audit log
ID_RE = re.compile(r'cmpl-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')


def _need(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def observe_direct(response, prompt, budget):
    """Strict parser for the WORKER's own SSE stream (one token per frame; the final token frame
    carries finish_reason; first frame carries prompt_token_ids; no usage). Same stamping as
    observe_stream: token_unix_ns[i] / done_unix_ns are time.time_ns() at receipt of the read batch."""
    r = {'contract_satisfied': False, 'outcome': 'protocol_error', 'token_ids': [], 'token_unix_ns': [],
         'finish_count': 0, 'done_count': 0, 'done_unix_ns': None, 'response_id': None, 'response_bytes': 0}
    pending = b''; data_line = None
    try:
        while True:
            chunk = response.read1(4096)
            if not chunk:
                if pending or data_line is not None or r['done_count'] != 1:
                    raise ValueError
                r['contract_satisfied'] = bool(r['token_ids']); r['outcome'] = 'complete' if r['contract_satisfied'] else 'protocol_error'
                return r
            recv = time.time_ns(); r['response_bytes'] += len(chunk)
            if r['response_bytes'] > 1048576:
                raise ValueError
            pending += chunk
            while b'\n' in pending:
                line, pending = pending.split(b'\n', 1)
                if len(line) > 65536 or b'\r' in line:
                    raise ValueError
                if line:
                    if data_line is not None or not line.startswith(b'data: '):
                        raise ValueError
                    data_line = line[6:]; continue
                if data_line is None:
                    continue
                data, data_line = data_line, None
                if r['done_count']:
                    raise ValueError
                if data == b'[DONE]':
                    if r['finish_count'] != 1:
                        raise ValueError
                    r['done_count'] += 1; r['done_unix_ns'] = recv; continue
                f = _json(data)
                if (not isinstance(f, dict) or set(f) != {'id', 'object', 'created', 'model', 'choices'} or f['object'] != 'text_completion'
                        or not isinstance(f['id'], str) or not ID_RE.fullmatch(f['id']) or type(f['created']) is not int
                        or not isinstance(f['model'], str) or not isinstance(f['choices'], list) or len(f['choices']) != 1 or r['finish_count']):
                    raise ValueError
                if r['response_id'] is None:
                    r['response_id'] = f['id']
                if f['id'] != r['response_id']:
                    raise ValueError
                c = f['choices'][0]; first = not r['token_ids']
                if (not isinstance(c, dict) or set(c) - {'index', 'text', 'token_ids', 'finish_reason', 'prompt_token_ids'}
                        or {'index', 'text', 'token_ids', 'finish_reason'} - set(c) or c['index'] != 0 or type(c['index']) is not int
                        or type(c['token_ids']) is not list or len(c['token_ids']) != 1 or type(c['token_ids'][0]) is not int or c['token_ids'][0] < 0
                        or not isinstance(c['text'], str) or ('prompt_token_ids' in c) != first or (first and c['prompt_token_ids'] != prompt)
                        or c['finish_reason'] not in (None, 'stop', 'length') or len(r['token_ids']) + 1 > budget):
                    raise ValueError
                r['token_ids'].append(c['token_ids'][0]); r['token_unix_ns'].append(recv)
                if c['finish_reason'] is not None:
                    r['finish_count'] += 1
            if len(pending) > 65536:
                raise ValueError
    except (TimeoutError, socket.timeout):
        r['outcome'] = 'timeout'; return r
    except (OSError, http.client.HTTPException):
        r['outcome'] = 'transport_error'; return r
    except (ValueError, TypeError, KeyError, IndexError, RecursionError):
        return r


def request_body(path, model, prompt, budget):
    body = {'model': model, 'prompt': prompt, 'max_tokens': budget, 'temperature': 0, 'n': 1, 'stream': True}
    if path == 'direct':
        body['return_token_ids'] = True  # the worker requires it; the coordinator injects it itself
    return body


def stream_once(path, origin, spec, budget=20, transport=HTTPTransport, timeout=40):
    """One request over one connection. Returns the raw observation (+ request_unix_ns); raises on transport failure."""
    _need(path in PATHS, 'unknown path')
    body = request_body(path, spec['model'], spec['prompt_ids'], budget)
    observe = observe_direct if path == 'direct' else observe_stream
    start = time.time_ns()
    with transport().stream(origin, body, timeout) as response:
        r = observe(response, spec['prompt_ids'], budget)
    r['request_unix_ns'] = start
    return r


def make_row(path, i, r, ref):
    """Row fields: path, i, ttft_s, e2e_s, tokens_per_s, match.  ttft = request start -> first token frame
    receipt; e2e = request start -> [DONE] receipt; tokens_per_s = tokens / e2e (includes the prefill)."""
    ids = r['token_ids']
    match = (ids == ref and r['contract_satisfied'] is True and r['outcome'] == 'complete' and r['finish_count'] == 1 and r['done_count'] == 1
             and len(r['token_unix_ns']) == len(ids) and r['done_unix_ns'] is not None)
    row = {'path': path, 'i': i, 'match': bool(match), 'finish': r['finish_count'], 'done': r['done_count'], 'response_id': r['response_id']}
    if match:
        ttft = (r['token_unix_ns'][0] - r['request_unix_ns']) / 1e9; e2e = (r['done_unix_ns'] - r['request_unix_ns']) / 1e9
        _need(0 < ttft <= e2e, 'inconsistent request timing')
        row.update(ttft_s=round(ttft, 6), e2e_s=round(e2e, 6), tokens_per_s=round(len(ids) / e2e, 6))
    return row


def run_stage(origins, request, ref, n=N_MEASURED, pause=PAUSE_S, sleep=time.sleep):
    """origins: {'direct':url,'coordinator':url}; request(path, origin) -> raw observation.
    Order: 1 discarded warm-up per path (direct, coordinator) then n measured pairs alternating direct, coordinator.
    Any non-matching request aborts (fail closed) with the rows so far attached to the exception as .partial."""
    warm, rows = [], []
    def go(path, i, sink):
        sleep(pause)
        row = make_row(path, i, request(path, origins[path]), ref); sink.append(row)
        _need(row['match'], 'overhead request did not match the reference / finish / DONE contract')
    try:
        for path in PATHS:
            go(path, -1, warm)
        for i in range(n):
            for path in PATHS:
                go(path, i, rows)
    except Exception as e:
        e.partial = {'warmup': warm, 'rows': rows}
        raise
    return {'warmup': warm, 'rows': rows}
