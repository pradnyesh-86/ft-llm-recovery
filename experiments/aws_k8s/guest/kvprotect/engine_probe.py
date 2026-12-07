"""Explicit, healthy streaming-completion contract probe (no KV evidence)."""
import argparse
import http.client
import json
import math
from queue import Empty, Queue
import socket
import threading
from typing import Any, Dict, List, NoReturn, Optional
from urllib.parse import SplitResult, urlsplit


def _integer(value: Any, upper: int) -> bool:
    return type(value) is int and 0 < value <= upper


def _ids(value: Any) -> bool:
    return isinstance(value, list) and all(
        type(token) is int and 0 <= token <= 2 ** 63 - 1 for token in value)


def _origin(value: Any) -> SplitResult:
    if (not isinstance(value, str) or len(value) > 4096 or
            any(c.isspace() or ord(c) < 33 for c in value) or
            any(c in value for c in '?#!\\%')):
        raise ValueError
    parsed = urlsplit(value)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname or
            parsed.username is not None or parsed.path not in ('', '/') or
            parsed.netloc.endswith(':') or
            not _integer(parsed.port or (443 if parsed.scheme == 'https' else 80), 65535) or
            parsed.port == 0):
        raise ValueError
    return parsed


def _unique(pairs: List[tuple]) -> Dict[str, Any]:
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError
        value[key] = item
    return value


def _json(data: bytes) -> Any:
    value = json.loads(data.decode('utf-8'), object_pairs_hook=_unique)
    # Reject NaN/infinity (including float overflow) and unpaired surrogates.
    json.dumps(value, allow_nan=False, ensure_ascii=False).encode('utf-8')
    return value


def _accept_frame(value: bytes, prompt: List[int], budget: int,
                  result: Dict[str, Any]) -> None:
    frame = _json(value)
    frame_keys = {'id', 'object', 'created', 'model', 'system_fingerprint', 'choices', 'usage',
                  'kv_transfer_params'}
    choice_keys = {'index', 'text', 'token_ids', 'prompt_token_ids', 'finish_reason',
                   'stop_reason', 'logprobs', 'weight_versions'}
    if (not isinstance(frame, dict) or set(frame) - frame_keys or
            frame.get('kv_transfer_params') is not None or
            not isinstance(frame.get('choices'), list) or len(frame['choices']) != 1 or
            result['finish_seen']):
        raise ValueError
    for key in ('id', 'object', 'model'):
        if key in frame and not isinstance(frame[key], str):
            raise ValueError
    if ('created' in frame and (type(frame['created']) is not int or
            not -(2 ** 63) <= frame['created'] < 2 ** 63)):
        raise ValueError
    choice = frame['choices'][0]
    if (not isinstance(choice, dict) or set(choice) - choice_keys or
            choice.get('weight_versions') is not None or
            type(choice.get('index')) is not int or choice['index'] != 0 or
            not _ids(choice.get('token_ids'))):
        raise ValueError
    echo = choice.get('prompt_token_ids')
    if ((not result['prompt_echo_matched'] and echo is None) or
            (echo is not None and (not _ids(echo) or echo != prompt))):
        raise ValueError
    ids = choice['token_ids']
    text = choice.get('text', '')
    finish = choice.get('finish_reason')
    stop = choice.get('stop_reason')
    if (not isinstance(text, str) or (text and not ids) or
            result['generated_tokens'] + len(ids) > budget or
            choice.get('logprobs') is not None or
            (finish is not None and finish not in ('stop', 'length')) or
            (stop is not None and not (isinstance(stop, str) or
             type(stop) is int and -(2 ** 63) <= stop < 2 ** 63))):
        raise ValueError
    result['prompt_echo_matched'] = True
    result['generated_tokens'] += len(ids)
    result['finish_seen'] = finish is not None


class _LimitError(Exception):
    pass


def _read_stream(response: http.client.HTTPResponse, prompt: List[int], budget: int,
                 result: Dict[str, Any], read_bytes: int, frame_bytes: int,
                 total_bytes: int, max_frames: int) -> None:
    pending = b''
    event_data = None
    while True:
        remaining = total_bytes - result['response_bytes']
        if remaining <= 0:
            raise _LimitError
        data = response.read1(min(read_bytes, remaining))
        if not data:
            raise ValueError
        result['response_bytes'] += len(data)
        pending += data
        while b'\n' in pending:
            line, pending = pending.split(b'\n', 1)
            if line.endswith(b'\r'):
                line = line[:-1]
            if len(line) > frame_bytes:
                raise _LimitError
            if b'\r' in line:
                raise ValueError
            if line:
                if event_data is not None or not line.startswith(b'data: '):
                    raise ValueError
                event_data = line[6:]
                continue
            if event_data is None:
                continue
            if result['frames'] >= max_frames:
                raise _LimitError
            result['frames'] += 1
            if event_data == b'[DONE]':
                if not result['finish_seen'] or result['generated_tokens'] <= 0:
                    raise ValueError
                result['done_seen'] = True
                return
            _accept_frame(event_data, prompt, budget, result)
            event_data = None
        if len(pending.removesuffix(b'\r')) > frame_bytes:
            raise _LimitError


def _result(outcome: str) -> Dict[str, Any]:
    return {'contract_satisfied': False, 'outcome': outcome,
            'prompt_tokens': 0, 'generated_tokens': 0,
            'prompt_echo_matched': False, 'finish_seen': False,
            'done_seen': False, 'frames': 0, 'response_bytes': 0}


def probe(origin: str, model: str, prompt: List[int], max_tokens: int, *,
          read_timeout: float = 5.0, total_timeout: float = 15.0,
          read_bytes: int = 4096, frame_bytes: int = 2097152,
          total_bytes: int = 8388608, max_frames: int = 10000) -> Dict[str, Any]:
    """Send one explicit request and return allowlisted counts/booleans/outcome."""
    result = _result('invalid_input')
    try:
        parsed = _origin(origin)
        if (not isinstance(model, str) or not 0 < len(model) <= 512 or
                not _ids(prompt) or not 0 < len(prompt) <= 65536 or
                not _integer(max_tokens, 8192) or
                not all(type(v) in (int, float) and math.isfinite(v) and 0 < v <= cap
                        for v, cap in ((read_timeout, 30), (total_timeout, 120))) or
                not all(_integer(v, cap) for v, cap in
                        ((read_bytes, 65536), (frame_bytes, 2097152),
                         (total_bytes, 16777216), (max_frames, 16384)))):
            return result
    except (ValueError, TypeError, OverflowError):
        return result
    result['prompt_tokens'] = len(prompt)
    result['outcome'] = 'protocol_error'
    prompt = list(prompt)
    cls = http.client.HTTPSConnection if parsed.scheme == 'https' else http.client.HTTPConnection
    connection = cls(parsed.hostname or '', parsed.port, timeout=read_timeout)
    completed = Queue(maxsize=1)
    cancelled = threading.Event()
    active_socket: List[Optional[socket.socket]] = [None]

    def exchange() -> None:
        work = result.copy()
        try:
            connection.connect()
            active_socket[0] = connection.sock
            # A slow resolver must not send a request after the caller timed out.
            if cancelled.is_set():
                return
            payload = json.dumps({'model': model, 'prompt': prompt,
                                  'max_tokens': max_tokens, 'temperature': 0,
                                  'n': 1, 'stream': True, 'return_token_ids': True})
            connection.request('POST', '/v1/completions', payload,
                               {'Content-Type': 'application/json',
                                'Accept': 'text/event-stream'})
            with connection.getresponse() as response:
                if response.status != 200:
                    work['outcome'] = 'http_error'
                    return
                if (response.getheader('Content-Type', '').split(';', 1)[0].strip().lower() !=
                        'text/event-stream' or
                        response.getheader('Content-Encoding', 'identity').lower() != 'identity'):
                    return
                _read_stream(response, prompt, max_tokens, work, read_bytes, frame_bytes,
                             total_bytes, max_frames)
            work['contract_satisfied'] = True
            work['outcome'] = 'healthy'
        except _LimitError:
            work['outcome'] = 'limit_exceeded'
        except (socket.timeout, TimeoutError):
            work['outcome'] = 'timeout'
        except (OSError, http.client.HTTPException):
            work['outcome'] = 'transport_error'
        except (ValueError, TypeError, KeyError, IndexError, RecursionError):
            work['outcome'] = 'protocol_error'
        finally:
            connection.close()
            completed.put_nowait(work)

    # The foreground deadline also bounds DNS/header trickling, which a socket
    # inactivity timeout alone cannot bound. Only this thread performs HTTP I/O.
    threading.Thread(target=exchange, daemon=True).start()
    try:
        return completed.get(timeout=total_timeout)
    except Empty:
        result['outcome'] = 'timeout'
        return result
    finally:
        cancelled.set()
        sock = active_socket[0]
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        # argparse's ordinary diagnostics include user-supplied values.
        raise ValueError


def main(argv: Optional[List[str]] = None) -> int:
    parser = _Parser(prog='python -m kvprotect.engine_probe', allow_abbrev=False,
                     description='Opt-in healthy-stream contract probe. Remote runs may incur cost; '
                                 'obtain explicit run authorization first. No cost cap or KV proof.')
    parser.add_argument('--run', action='store_true', help='explicitly send one request')
    parser.add_argument('--origin', required=True, help='operator-trusted HTTP(S) origin')
    parser.add_argument('--model', required=True)
    parser.add_argument('--prompt-token-ids', required=True, help='nonempty JSON integer array')
    parser.add_argument('--max-tokens', required=True, type=int)
    parser.add_argument('--read-timeout', type=float, default=5)
    parser.add_argument('--total-timeout', type=float, default=15)
    parser.add_argument('--read-bytes', type=int, default=4096)
    parser.add_argument('--frame-bytes', type=int, default=2097152)
    parser.add_argument('--total-bytes', type=int, default=8388608)
    parser.add_argument('--max-frames', type=int, default=10000)
    try:
        args = parser.parse_args(argv)
        if not args.run:
            result = _result('opt_in_required')
        else:
            if len(args.prompt_token_ids) > 2097152:
                raise ValueError
            prompt = _json(args.prompt_token_ids.encode('utf-8'))
            result = probe(args.origin, args.model, prompt, args.max_tokens,
                           read_timeout=args.read_timeout, total_timeout=args.total_timeout,
                           read_bytes=args.read_bytes, frame_bytes=args.frame_bytes,
                           total_bytes=args.total_bytes, max_frames=args.max_frames)
    except (ValueError, TypeError, RecursionError, OverflowError):
        result = _result('invalid_input')
    except KeyboardInterrupt:
        result = _result('cancelled')
    print(json.dumps(result, sort_keys=True))
    if result['contract_satisfied']:
        return 0
    return 2 if result['outcome'] in ('invalid_input', 'opt_in_required') else 1


if __name__ == '__main__':
    raise SystemExit(main())
