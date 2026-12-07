#!/usr/bin/env python3
"""Build a pinned AWS Kubernetes experiment bundle from COMMITTED sources only.

Offline. No AWS, no network. Guest files come from `git archive` at an explicit commit, never from a
working tree, so every byte in the bundle maps to a commit hash. The two coordinator binaries come from
coordinator/build.sh (build/coordinators/), which verifies their SHA-256 against the pinned values.

  python3 experiments/aws_k8s/build_bundle.py --run-dir results/<YYYYMMDDTHHMMZ>-aws-k8s [--commit HEAD]

Writes <run-dir>/bundle/ (guest files + coordinator-linux-amd64 + run-config.json)
and <run-dir>/manifest.json. Refuses to overwrite an existing bundle or manifest.
"""
import argparse, datetime, hashlib, io, json, os, pathlib, re, shutil, subprocess, sys, tarfile

P = pathlib.Path
REPO = P(__file__).resolve().parents[2]
RESULTS = REPO / 'results'
COORD_DIR = P(os.environ.get('COORD_BIN_DIR') or REPO / 'build' / 'coordinators')
PATCH = REPO / 'coordinator' / 'llm-d-router-recovery.patch'
GUEST_PREFIX = 'experiments/aws_k8s/guest/'
RUN_DIR_RX = re.compile(r'[0-9]{8}T[0-9]{4}Z-aws-k8s(?:-[a-z0-9-]{1,40})?')


class BuildError(RuntimeError):
    pass


def need(ok, why):
    if not ok:
        raise BuildError(why)


def sh(*cmd, cwd=None, env=None, text=True):
    r = subprocess.run(list(cmd), cwd=cwd, env=env, capture_output=True, text=text, timeout=900)
    need(r.returncode == 0, f'command failed ({r.returncode}): {" ".join(map(str, cmd))}: '
                            f'{(r.stderr if text else r.stderr.decode(errors="replace"))[-400:]}')
    return r.stdout


def sha256(b):
    return hashlib.sha256(b).hexdigest()


def resolve(repo, rev):
    return sh('git', '-C', str(repo), 'rev-parse', '--verify', rev + '^{commit}').strip()


def on_remote(repo, commit):
    """True if some remote-tracking branch contains the commit."""
    out = sh('git', '-C', str(repo), 'branch', '-r', '--contains', commit)
    return any(l.strip() for l in out.splitlines())


def guest_files(commit):
    """Return {relative_path: bytes} for experiments/aws_k8s/guest at commit (committed bytes)."""
    raw = sh('git', '-C', str(REPO), 'archive', '--format=tar', commit, GUEST_PREFIX, text=False)
    files = {}
    with tarfile.open(fileobj=io.BytesIO(raw)) as t:
        for m in t.getmembers():
            if not m.isfile():
                need(m.isdir(), f'non-regular archive member {m.name}')
                continue
            rel = m.name[len(GUEST_PREFIX):]
            need(m.name.startswith(GUEST_PREFIX) and rel and '..' not in P(rel).parts, f'bad path {m.name}')
            fh = t.extractfile(m)
            if fh is None:
                raise BuildError(f'unreadable archive member {m.name}')
            files[rel] = (fh.read(), bool(m.mode & 0o111))
    need('run.sh' in files and 'trials.py' in files, 'guest tree lacks run.sh/trials.py')
    return files


def make_run_config(bounds, ref):
    """Exactly the keys guest/client.apply_config accepts (it rejects any extra key).

    The coordinator hash is NOT included: the guest pins it via trials.SHA and the
    manifest records it. Covered by test_build_bundle.py against the guest validator."""
    return {'run_id': bounds['run_id'], 'namespace': 'ft-' + bounds['run_id'][-14:],
            'reference_sha256': sha256(json.dumps(ref['expected_output']).encode())}


UPSTREAM = '647ca7cacd74de4fcc94b4717b72161de0f683b9'  # stock llm-d-router, U0 baseline arm and patch base


def copy_coordinator(name, out, patched):
    """Copy a binary built by coordinator/build.sh into the bundle and record its provenance."""
    src = COORD_DIR / name
    need(src.is_file(), f'missing {src}: run ./run.sh build first')
    data = src.read_bytes()
    need(data[:4] == b'\x7fELF' and data[18:20] == b'\x3e\x00', 'not a linux/amd64 ELF')
    out.write_bytes(data)
    return {'upstream_commit': UPSTREAM, 'patch_sha256': sha256(PATCH.read_bytes()) if patched else None,
            'built_by': 'coordinator/build.sh', 'sha256': sha256(data), 'bytes': len(data)}


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('--run-dir', required=True, type=P)
    a.add_argument('--commit', default='HEAD')
    a.add_argument('--allow-unpushed', action='store_true',
                   help='permit a commit not yet on any remote (recorded in manifest)')
    a.add_argument('--prompt-spec', default=None,
                   help='committed guest path prompts/longN.json that replaces client-reference.json (long-prompt runs)')
    v = a.parse_args()

    run = v.run_dir.resolve()
    need(run.parent == RESULTS and RUN_DIR_RX.fullmatch(run.name) and not v.run_dir.is_symlink(),
         'run dir must be results/<YYYYMMDDTHHMMZ>-aws-k8s[-suffix]')
    bounds_path = run / 'run-bounds.json'
    need(bounds_path.is_file(), 'missing run-bounds.json (run window) in run dir')
    bounds_bytes = bounds_path.read_bytes()
    bounds = json.loads(bounds_bytes)
    need(re.fullmatch(r'ft-llm-k8s-[0-9]{8}t[0-9]{4}z', bounds.get('run_id', '')), 'bad run_id in bounds')
    for p in (run / 'bundle', run / 'manifest.json'):
        need(not p.exists(), f'refusing to overwrite {p}')

    commit = resolve(REPO, v.commit)
    pushed = on_remote(REPO, commit)
    need(v.allow_unpushed or pushed, f'commit {commit} is not on any remote (push it or pass --allow-unpushed)')

    files = guest_files(commit)
    if v.prompt_spec:
        need(re.fullmatch(r'prompts/long[0-9]{2,5}\.json', v.prompt_spec or '') and v.prompt_spec in files, 'unknown --prompt-spec')
        files['client-reference.json'] = files[v.prompt_spec]
    ref = json.loads(files['client-reference.json'][0])
    prompt_spec = {'path': v.prompt_spec or 'client-reference.json', 'prompt_tokens': len(ref['prompt_ids']),
                   'sha256': sha256(files['client-reference.json'][0])}
    stage = run / '.bundle-staging'
    need(not stage.exists(), f'stale staging dir {stage}; move it to _to_delete/ and retry')
    stage.mkdir(mode=0o700)
    try:
        for rel, (data, exe) in sorted(files.items()):
            if rel.startswith('test_') or rel.endswith('README.md'):
                continue  # offline tests/docs are not shipped to the guest
            dst = stage / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(data)
            dst.chmod(0o755 if exe else 0o644)
        coord = copy_coordinator('coordinator-linux-amd64.recovery', stage / 'coordinator-linux-amd64', True)
        (stage / 'coordinator-linux-amd64').chmod(0o755)
        coord_up = copy_coordinator('coordinator-upstream-linux-amd64.647ca7c', stage / 'coordinator-upstream-linux-amd64', False)
        (stage / 'coordinator-upstream-linux-amd64').chmod(0o755)
        run_config = make_run_config(bounds, ref)
        (stage / 'run-config.json').write_text(json.dumps(run_config, indent=2, sort_keys=True) + '\n')
        inventory = []
        for f in sorted(x for x in stage.rglob('*') if x.is_file()):
            b = f.read_bytes()
            inventory.append({'path': str(f.relative_to(stage)), 'sha256': sha256(b), 'bytes': len(b)})
        stage.rename(run / 'bundle')
    except BaseException:
        # keep the partial staging dir for inspection; never delete evidence
        raise
    tools = {
        'python': sys.version.split()[0],
        'git': sh('git', '--version').strip(),
        'aws_cli': (sh(shutil.which(os.environ.get('AWS_CLI') or 'aws'), '--version').strip()
                    if shutil.which(os.environ.get('AWS_CLI') or 'aws') else None),
    }
    manifest = {
        'schema': 'ft-llm/aws-k8s-manifest/v1',
        'created_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),
        'pinning': 'pinned' if pushed else 'pinned-local-unpushed',
        'commits': {'repo': commit, 'pushed': pushed},
        'coordinator': coord,
        'coordinator_upstream': coord_up,
        'run_bounds': {'sha256': sha256(bounds_bytes), **{k: bounds.get(k) for k in (
            'run_id', 'region', 'instance_type', 'max_usd', 'max_faults', 'start_utc',
            'cleanup_by_utc', 'hard_stop_utc')}},
        'run_config': run_config,
        'prompt_spec': prompt_spec,
        'bundle_files': inventory,
        'tools': tools,
    }
    (run / 'manifest.json').write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
    print(json.dumps({'manifest': str(run / 'manifest.json'), 'pinning': manifest['pinning'],
                      'coordinator_sha256': coord['sha256'], 'files': len(inventory)}, indent=2))
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except BuildError as e:
        print('build_bundle refused:', e, file=sys.stderr)
        sys.exit(2)
