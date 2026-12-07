#!/usr/bin/env python3
"""Download the pinned Qwen3-0.6B files into models/Qwen3-0.6B and verify each SHA-256 (stdlib only).

    python3 experiments/fetch_model.py [--dest models/Qwen3-0.6B]

The repository, revision and per-file hashes come from experiments/aws_k8s/guest/model-manifest.json, the same pin
the AWS and GKE runs use. Files that are already present with the right hash are skipped. Only the Modal runs need a
local copy; AWS and GKE download the model on the cloud machine.
"""
import argparse, hashlib, json, os, pathlib, sys, urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
MANIFEST = ROOT / 'experiments/aws_k8s/guest/model-manifest.json'


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--dest', default=str(ROOT / 'models/Qwen3-0.6B'))
    a = ap.parse_args()
    m = json.loads(MANIFEST.read_text())
    dest = pathlib.Path(a.dest)
    dest.mkdir(parents=True, exist_ok=True)
    for f in m['files']:
        target = dest / f['path']
        if target.is_file() and target.stat().st_size == f['size_bytes'] and sha256(target) == f['sha256']:
            print('ok      ', f['path'])
            continue
        url = 'https://huggingface.co/%s/resolve/%s/%s' % (m['repository'], m['revision'], f['path'])
        print('download', f['path'], '(%.1f MB)' % (f['size_bytes'] / 1e6), flush=True)
        part = target.with_name(target.name + '.part')
        with urllib.request.urlopen(url, timeout=60) as r, open(part, 'wb') as out:
            for block in iter(lambda: r.read(1 << 20), b''):
                out.write(block)
        got = sha256(part)
        if got != f['sha256']:
            os.replace(part, target.with_name(target.name + '.bad'))
            sys.exit('sha256 mismatch for %s: %s (expected %s)' % (f['path'], got, f['sha256']))
        os.replace(part, target)
    print('model ready in', dest)


if __name__ == '__main__':
    main()
