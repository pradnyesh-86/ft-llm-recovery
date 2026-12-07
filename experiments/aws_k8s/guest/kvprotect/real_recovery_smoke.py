"""Bounded coordinator SSE observer and single-connection HTTP transport."""
from contextlib import contextmanager
import http.client, json, re, socket, threading, time
from typing import Any, Dict, List, Optional
from kvprotect.engine_probe import _ids, _json, _origin

def observe_stream(response, prompt, budget, on_barrier=None, on_finish=None) -> Dict[str, Any]:
    """Parse the coordinator wire, which intentionally omits prompt/owner echoes."""
    result = {'contract_satisfied': False, 'outcome': 'protocol_error',
              'token_ids': [], 'finish_count': 0, 'done_count': 0,
              'observed_frame_fields': [], 'observed_choice_fields': [],
              'response_id': None, 'events': [], 'response_bytes': 0,
              'token_unix_ns': [], 'done_unix_ns': None}
    pending = b''
    data_line = None
    offered = False
    envelope_keys = set()
    choice_keys = set()
    started = time.monotonic()
    recv_ns = None
    try:
        while True:
            chunk = response.read1(4096)
            if not chunk:
                if pending or data_line is not None or result['done_count'] != 1:
                    raise ValueError
                result['contract_satisfied'] = bool(result['token_ids'])
                result['outcome'] = 'complete' if result['contract_satisfied'] else 'protocol_error'
                return result
            # Wall-clock receipt of this read batch; stamps tokens/DONE parsed from it.
            recv_ns = time.time_ns()
            result['response_bytes'] += len(chunk)
            if result['response_bytes'] > 1048576:
                raise ValueError
            pending += chunk
            while b'\n' in pending:
                line, pending = pending.split(b'\n', 1)
                line = line.removesuffix(b'\r')
                if len(line) > 65536 or b'\r' in line:
                    raise ValueError
                if line:
                    if data_line is not None or not line.startswith(b'data: '):
                        raise ValueError
                    data_line = line[6:]
                    continue
                if data_line is None:
                    continue
                if result['done_count'] or len(result['events']) >= 256:
                    raise ValueError
                data, data_line = data_line, None
                if data == b'[DONE]':
                    if result['finish_count'] != 1:
                        raise ValueError
                    result['done_count'] += 1
                    result['done_unix_ns'] = recv_ns
                    result['events'].append({'kind': 'done', 'elapsed_s': time.monotonic()-started})
                    continue
                f = _json(data)
                if (not isinstance(f, dict) or set(f) - {'id', 'object', 'created', 'model',
                        'system_fingerprint', 'choices', 'usage'} or
                        f.get('object') != 'text_completion' or
                        not isinstance(f.get('id'), str) or
                        not re.fullmatch(r'cmpl-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', f['id']) or
                        ('created' in f and (type(f['created']) is not int or
                                            not -(2**63) <= f['created'] < 2**63)) or
                        ('model' in f and not isinstance(f['model'], str)) or
                        not isinstance(f.get('choices'), list) or len(f['choices']) != 1 or
                        result['finish_count']):
                    raise ValueError
                if result['response_id'] is None:
                    result['response_id'] = f['id']
                if f['id'] != result['response_id']:
                    raise ValueError
                c = f['choices'][0]
                if (not isinstance(c, dict) or set(c) - {'index', 'text', 'token_ids',
                        'finish_reason', 'prompt_token_ids', 'stop_reason', 'logprobs'} or
                        type(c.get('index')) is not int or c['index'] != 0 or
                        not _ids(c.get('token_ids')) or c.get('prompt_token_ids') is not None or
                        c.get('logprobs') is not None or not isinstance(c.get('text', ''), str) or
                        (c.get('text') and not c['token_ids']) or
                        len(result['token_ids']) + len(c['token_ids']) > budget):
                    raise ValueError
                finish = c.get('finish_reason')
                if finish is not None:
                    if finish not in ('stop', 'length') or c['token_ids']:
                        raise ValueError
                    usage = f.get('usage')
                    if usage != {'prompt_tokens': len(prompt),
                                 'completion_tokens': len(result['token_ids']),
                                 'total_tokens': len(prompt)+len(result['token_ids'])}:
                        raise ValueError
                    result['finish_count'] += 1
                    if on_finish:
                        on_finish()
                elif f.get('usage') is not None:
                    raise ValueError
                result['token_ids'].extend(c['token_ids'])
                result['token_unix_ns'].extend([recv_ns] * len(c['token_ids']))
                envelope_keys.update(f)
                choice_keys.update(c)
                result['observed_frame_fields'] = sorted(envelope_keys)
                result['observed_choice_fields'] = sorted(choice_keys)
                result['events'].append({'kind': 'finish' if finish else 'delta',
                                         'token_ids': list(c['token_ids']),
                                         'elapsed_s': time.monotonic()-started})
            if len(pending) > 65536:
                raise ValueError
            # Drain this read batch first: never inject after an already observed finish/DONE.
            if on_barrier and not offered:
                count = len(result['token_ids'])
                if result['finish_count'] or count > 4:
                    raise ValueError('fault barrier missed')
                if count == 4 and not pending and data_line is None:
                    offered = True
                    on_barrier(list(result['token_ids']))
    except (TimeoutError, socket.timeout):
        result['outcome'] = 'timeout'
        if on_finish:
            on_finish()
        return result
    except (OSError, http.client.HTTPException):
        result['outcome'] = 'transport_error'
        if on_finish:
            on_finish()
        return result
    except (ValueError, TypeError, KeyError, IndexError, RecursionError):
        if on_finish:
            on_finish()
        return result


class HTTPTransport:
    """One connection per request, no redirects/proxies/retries; absolute I/O deadline."""
    @contextmanager
    def stream(self, origin, payload, timeout):
        parsed = _origin(origin)
        cls = http.client.HTTPSConnection if parsed.scheme == 'https' else http.client.HTTPConnection
        connection = cls(parsed.hostname or '', parsed.port, timeout=timeout)
        active_socket: List[Optional[socket.socket]] = [None]
        expired = threading.Event()
        def stop():
            expired.set()
            # HTTP/1.0 and Connection: close detach connection.sock on headers.
            sock = active_socket[0]
            if sock is not None:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        timer = threading.Timer(timeout, stop)
        timer.daemon = True
        timer.start()
        try:
            connection.connect()
            active_socket[0] = connection.sock
            if expired.is_set():
                raise TimeoutError
            connection.request('POST', '/v1/completions', json.dumps(payload),
                               {'Content-Type': 'application/json', 'Accept': 'text/event-stream'})
            response = connection.getresponse()
            if (response.status != 200 or
                    response.getheader('Content-Type', '').split(';')[0].strip().lower() !=
                    'text/event-stream' or
                    response.getheader('Content-Encoding', 'identity').lower() != 'identity'):
                raise ValueError
            yield response
            if expired.is_set():
                raise TimeoutError
        finally:
            timer.cancel()
            connection.close()


