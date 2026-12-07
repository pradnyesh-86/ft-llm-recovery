"""Shared test helpers (not a test module)."""
import atexit, json, pathlib, shutil, tempfile
import controller as c
P=pathlib.Path
BOUNDS={'run_id':'ft-llm-k8s-20261124t1430z','region':'eu-north-1','instance_type':'m7i-flex.large','max_ec2':1,'max_usd':5,'max_faults':2,'start_utc':'2026-11-24T14:30:00+00:00','cleanup_by_utc':'2026-11-24T15:15:00+00:00','hard_stop_utc':'2026-11-24T15:30:00+00:00'}
def make_run(**over):
 """Fresh run dir (resolved, outside the code dir) with run-bounds.json and infra/. Returns (run, infra)."""
 tmp=P(tempfile.mkdtemp(prefix='ftinfra-test-')).resolve(); atexit.register(shutil.rmtree,tmp,True); run=tmp/'run'; run.mkdir(); b={**BOUNDS,**over}
 for k in [k for k,v in b.items() if v is None]: del b[k]
 (run/'run-bounds.json').write_text(json.dumps(b)); infra=run/'infra'; infra.mkdir(mode=0o700); return run,infra
