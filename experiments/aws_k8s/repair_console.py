#!/usr/bin/env python3
"""Rebuild guest FTK8S_DATA records from raw/console.log, removing EC2 console-inserted timestamps.

EC2 get-console-output inserts '[YYYY-MM-DDTHH:MM:SS.ffffff]' into long serial lines (observed
roughly every ~1 KiB in run 20261125T0615Z). The controller's raw/guest-data.jsonl therefore kept 4
long records as 'unparsed'. This tool never edits raw files. It writes
<run>/raw/guest-data.repaired.jsonl and verifies the result against the guest's own evidence-digest
(sha256 over all records). Integrity is claimed only if the digest matches exactly.

  python3 experiments/aws_k8s/repair_console.py --run-dir results/<run>
"""
import argparse, hashlib, json, pathlib, re, sys

STAMP = re.compile(r'\[\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}\]')
PREFIX = 'FTK8S_DATA:'
CRED = re.compile(r'(?:AKIA|ASIA)[A-Z0-9]{16}|X-Amz-Signature=|-----BEGIN [A-Z ]*PRIVATE KEY')


def records_from_console(text):
    out, bad = {}, []
    for raw in text.splitlines():
        line = raw.strip().rstrip('\r')
        i = line.find(PREFIX)
        if i < 0:
            continue
        body = STAMP.sub('', line[i + len(PREFIX):])
        try:
            rec = json.loads(body)
        except ValueError as e:
            bad.append((body[:80], str(e)))
            continue
        if not (isinstance(rec, dict) and len(rec) == 1):
            bad.append((body[:80], 'not a single-key record'))
            continue
        (name, data), = rec.items()
        if name in out and out[name] != data:
            raise SystemExit(f'conflicting duplicate record {name!r}')
        out[name] = data
    return out, bad


def digest(records):
    """Same as guest client.evidence_digest / metrics.digest_of_records (excludes evidence-digest)."""
    h = hashlib.sha256(); n = total = 0
    for name in sorted(k for k in records if k != 'evidence-digest'):
        b = (name + '\n' + json.dumps(records[name], sort_keys=True, separators=(',', ':'), allow_nan=False) + '\n').encode()
        h.update(b); n += 1; total += len(b)
    return {'sha256': h.hexdigest(), 'bytes': total, 'n': n}


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('--run-dir', required=True, type=pathlib.Path)
    v = a.parse_args()
    raw = v.run_dir / 'raw'
    out_path = raw / 'guest-data.repaired.jsonl'
    if out_path.exists():
        raise SystemExit(f'refusing to overwrite {out_path}')
    text = (raw / 'console.log').read_text(errors='replace')
    if CRED.search(text):
        raise SystemExit('credential-like content in console.log; not processing')
    records, bad = records_from_console(text)
    want = records.get('evidence-digest')
    got = digest(records)
    ok = want is not None and {k: want.get(k) for k in ('sha256', 'bytes', 'n')} == got
    with out_path.open('x') as f:
        for name in sorted(records):
            f.write(json.dumps({name: records[name]}, separators=(',', ':')) + '\n')
    report = {'records': len(records), 'unparseable_lines': len(bad), 'bad_samples': bad[:3],
              'guest_digest': want, 'recomputed_digest': got, 'digest_match': ok,
              'stamps_pattern': STAMP.pattern, 'output': str(out_path)}
    (raw / 'guest-data.repair-report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))
    return 0 if ok and not bad else 2


if __name__ == '__main__':
    sys.exit(main())
