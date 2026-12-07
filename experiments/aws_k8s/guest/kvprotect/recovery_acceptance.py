"""Standalone trusted-coordinator trace check, without external provenance claims."""
import json
import os
import stat


def _integer(value, low=0, high=2**64 - 1):
    return type(value) is int and low <= value <= high


def _identity(value):
    return (type(value) is str and bool(value) and
            not any(c.isspace() or ord(c) < 32 or 0xD800 <= ord(c) <= 0xDFFF for c in value))


def _ids(value, limit, nonempty=False):
    return (type(value) is list and int(nonempty) <= len(value) <= limit and
            all(_integer(v, high=2**63 - 1) for v in value))


def _unique(pairs):
    value = {}
    for key, item in pairs:
        _require(key not in value)
        value[key] = item
    return value


def _invalid_number(value):
    raise ValueError


def _read(audit_path):
    fd = os.open(audit_path, os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        _require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode))
        raw = stream.read(4194305)
    _require(0 < len(raw) <= 4194304 and raw.endswith(b'\n'))
    lines = raw.decode('utf-8').split('\n')[:-1]
    _require(0 < len(lines) <= 32768 and all(lines))
    rows = [json.loads(line, object_pairs_hook=_unique,
                       parse_float=_invalid_number, parse_constant=_invalid_number) for line in lines]
    for seq, row in enumerate(rows, 1):
        _structure(row, seq)
    return rows


def _structure(r: dict, seq: int):
    base = {'schema_version', 'seq', 'time_unix_nano', 'logical_id', 'event', 'accepted_count'}
    owner = {'pod_uid', 'incarnation', 'epoch'}
    extras = {'request': set(), 'upstream_request': owner | {'prompt_ids', 'remaining_budget'},
              'upstream_response': owner, 'accepted': owner | {'token_ids', 'position'},
              'attempt_failed': owner | {'reason'}, 'fence': owner,
              'stale_rejected': {'current_epoch'}, 'final': owner | {'result'}}
    _require(type(r) is dict and type(r.get('event')) is str and r['event'] in extras)
    event = r['event']
    required = base | extras[event]
    allowed = required | ({'finish'} if event == 'accepted' else set())
    if event == 'stale_rejected':
        allowed |= owner
    _require(required <= set(r) <= allowed)
    _require(_integer(r['schema_version'], 1, 1) and _integer(r['seq'], seq, seq))
    _require(_integer(r['time_unix_nano'], -2**63, 2**63 - 1))
    _require(_identity(r['logical_id']) and _integer(r['accepted_count'], high=8192))
    for key in ('incarnation', 'epoch', 'current_epoch'):
        if key in r:
            _require(_integer(r[key], 1))
    if 'pod_uid' in r:
        _require(_identity(r['pod_uid']) and 'incarnation' in r)
    if event == 'stale_rejected':
        _require(('pod_uid' in r) == ('incarnation' in r))
    if 'prompt_ids' in r:
        _require(_ids(r['prompt_ids'], 65536 + 8192, True))
        _require(_integer(r['remaining_budget'], 1, 8192))
    if 'token_ids' in r:
        _require(_ids(r['token_ids'], 8192) and _integer(r['position']))
    if 'finish' in r:
        _require(r['finish'] in ('stop', 'length'))
    if 'reason' in r:
        _require(r['reason'] in ('upstream_transport', 'upstream_status', 'upstream_stream', 'attempt_timeout'))
    if 'result' in r:
        _require(r['result'] in ('complete', 'failed', 'canceled', 'client_write_failed'))


def _require(condition):
    if not condition:
        raise ValueError


def _trace(rows, wire, prompt, budget, first_uid, next_uid):
    _require(wire['contract_satisfied'] is True and wire['outcome'] == 'complete')
    _require(type(wire['finish_count']) is int and wire['finish_count'] == 1)
    _require(type(wire['done_count']) is int and wire['done_count'] == 1)
    _require(first_uid != next_uid)
    selected = [r for r in rows if r['logical_id'] == wire['response_id']]
    state, owner, initial, position = 'start', ('', 0, 0), ('', 0, 0), 0
    tokens, prefix, replacement_output, finished = [], 0, 0, False
    for r in selected:
        event = r['event']
        if event == 'stale_rejected':
            _require(state in ('a_stream', 'b_stream'))
            _require(r['current_epoch'] == owner[2])
            supplied = (r.get('pod_uid'), r.get('incarnation'), r.get('epoch', 0))
            _require(supplied != owner and r['accepted_count'] == len(tokens))
            continue
        if event == 'request':
            _require(state == 'start')
            state = 'a_dispatch'
        elif event == 'upstream_request':
            new_owner = (r['pod_uid'], r['incarnation'], r['epoch'])
            if state == 'a_dispatch':
                _require(new_owner[0] == first_uid)
                initial = new_owner
                state = 'a_headers'
            else:
                _require(state == 'b_dispatch' and new_owner[0] == next_uid)
                _require(new_owner[2] > initial[2] and len(tokens) > 0)
                prefix = len(tokens)
                state = 'b_headers'
            _require(r['prompt_ids'] == prompt + tokens)
            _require(r['remaining_budget'] == budget - len(tokens) > 0)
            owner = new_owner
        else:
            _require((r['pod_uid'], r['incarnation'], r['epoch']) == owner)
            if event == 'upstream_response':
                _require(state in ('a_headers', 'b_headers'))
                state = 'a_stream' if state == 'a_headers' else 'b_stream'
            elif event == 'accepted':
                _require(state in ('a_stream', 'b_stream') and not finished)
                _require(r['position'] == position)
                position += 1
                tokens.extend(r['token_ids'])
                _require(len(tokens) <= budget)
                if state == 'b_stream':
                    replacement_output += len(r['token_ids'])
                finished = 'finish' in r
            elif event == 'attempt_failed':
                _require(state == 'a_stream' and tokens and not finished)
                state = 'fence'
            elif event == 'fence':
                _require(state == 'fence')
                state = 'b_dispatch'
            elif event == 'final':
                _require(state == 'b_stream' and finished and replacement_output > 0)
                _require(r['result'] == 'complete')
                state = 'complete'
            else:
                raise ValueError
        _require(r['accepted_count'] == len(tokens))
    _require(state == 'complete' and tokens == wire['token_ids'])
    return {'response_id': wire['response_id'], 'accepted_count': len(tokens),
            'accepted_frame_count': position, 'initial_accepted_count': prefix,
            'replacement_accepted_count': replacement_output}


def verify_audit(audit_path, wire_report: dict, prompt_ids: list, budget: int,
                 initial_uid: str, replacement_uid: str) -> dict:
    """Return a sanitized decision; external provenance is always required."""
    result = {'mechanism_trace_valid': False, 'real_recovery_proven': False,
              'requires_external_fault_and_engine_provenance': True,
              'reason': 'invalid_evidence'}
    try:
        _require(type(wire_report) is dict)
        _require(_identity(wire_report.get('response_id')))
        _require(_ids(wire_report.get('token_ids'), 8192, True))
        _require(_ids(prompt_ids, 65536, True) and _integer(budget, 1, 8192))
        _require(_identity(initial_uid) and _identity(replacement_uid))
        rows = _read(audit_path)
        detail = _trace(rows, wire_report, prompt_ids, budget, initial_uid, replacement_uid)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return result
    result.update(detail, mechanism_trace_valid=True, reason='mechanism_trace_valid')
    return result
