"""One connection per arm; durable, exclusive reservations; no retry on ambiguity."""
from contextlib import closing
import datetime, hashlib, http.client, json, os, pathlib, re, socket, subprocess, time, uuid
from itertools import zip_longest
from kvprotect.real_recovery_smoke import HTTPTransport, observe_stream
ROOT=pathlib.Path(__file__).resolve().parent
OUT=pathlib.Path('/var/tmp/ft-k8s-evidence')
SPEC=json.loads((ROOT/'client-reference.json').read_text()); PROMPT=SPEC['prompt_ids']
# PINNED_REF: the historical 20-token reference computed on the Mac (ARM). Kept for integrity checks and as a
# recorded cross-platform comparison only. REF: the run's correctness reference, set ONCE by set_reference()
# from the same-platform calibration (user decision 2026-11-25, option 1). Every gate reads client.REF.
PINNED_REF=SPEC['expected_output']; REF=None
# Run parameters come ONLY from the bundle's run-config.json (see load_config); until then they are None
# and every Kubernetes call is impossible (K is None).
RUN=None; NS=None; K=None; CONFIG=None
PREFILL_BOUND_S_PER_TOKEN=0.15  # generous CPU prefill bound for long prompts (AWS m7i-flex.large, 2 vCPU); bounds only, never gates
STREAM_TIMEOUT_S=40 if len(PROMPT)<=16 else int(40+2*len(PROMPT)*PREFILL_BOUND_S_PER_TOKEN)  # healthy prefill + recovery prefill + decode; whole-stream bound for one 20-token request (platform adapters may rebind; not a correctness gate)
PREFILL_ALLOWANCE_NS=0 if len(PROMPT)<=16 else int(len(PROMPT)*PREFILL_BOUND_S_PER_TOKEN*1e9)  # extra fault-budget time for long-prompt prefill
ATTEMPT_STALL_S=None if len(PROMPT)<=16 else int(10+len(PROMPT)*PREFILL_BOUND_S_PER_TOKEN)  # coordinator --experimental-recovery-attempt-stall (None = default 10 s)
CLOCK_ASSUMPTION='single VM: coordinator audit time_unix_nano, worker time_unix_ns and client time.time_ns() are all CLOCK_REALTIME of one node'
def need(ok,reason):
    if not ok: raise RuntimeError(reason)
def reference_digest(ref=None):
    """sha256 of json.dumps(ids) (default separators). Default = PINNED_REF, exactly as build_bundle.py writes run-config.json."""
    return hashlib.sha256(json.dumps(PINNED_REF if ref is None else ref).encode()).hexdigest()
def set_reference(ids):
    """Install the calibrated same-platform reference. Exactly once per process; 20 non-negative ints."""
    global REF
    need(REF is None,'reference already set')
    need(type(ids) is list and len(ids)==len(PINNED_REF)==20 and all(type(x) is int and x>=0 for x in ids),'calibrated reference shape')
    REF=list(ids);return REF
def _reset_reference_for_tests(ids=None):
    global REF
    REF=None if ids is None else list(ids)
def _unique(pairs):
    d={}
    for k,v in pairs:
        need(k not in d,'duplicate key');d[k]=v
    return d
def apply_config(cfg):
    """Validate and install {run_id,namespace,reference_sha256}. Never accepts the shared 'llm-recovery', 'default' or kube-* namespaces; trials creates the namespace with `create`, so a pre-existing one fails closed."""
    global RUN,NS,K,CONFIG
    need(type(cfg) is dict and set(cfg)=={'run_id','namespace','reference_sha256'} and all(type(v) is str for v in cfg.values()),'run-config shape')
    run,ns,digest=cfg['run_id'],cfg['namespace'],cfg['reference_sha256']
    need(re.fullmatch(r'[a-z0-9][a-z0-9-]{4,38}[a-z0-9]',run),'run-config run_id')
    need(re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,40}[a-z0-9])?',ns) and ns not in ('llm-recovery','default') and not ns.startswith('kube-'),'run-config namespace')
    need(re.fullmatch(r'[0-9a-f]{64}',digest) and digest==reference_digest(),'run-config reference_sha256')
    RUN,NS,CONFIG=run,ns,dict(cfg)
    K=['/usr/local/bin/k3s','kubectl','--kubeconfig=/etc/rancher/k3s/k3s.yaml','--request-timeout=10s','-n',NS]
    return CONFIG
def load_config(path=None):
    p=pathlib.Path(path) if path is not None else ROOT/'run-config.json'
    try:cfg=json.loads(p.read_text(),object_pairs_hook=_unique)
    except (OSError,ValueError,RuntimeError) as e:raise RuntimeError('run-config missing or invalid') from e
    return apply_config(cfg)
def evidence_digest(out=None):
    """Completeness digest over the top-level <name>.json records, sorted by file name.
    Per record the hashed bytes are  name + LF + canonical JSON(sort_keys, compact) + LF.  The host can recompute it from FTK8S_DATA lines."""
    h=hashlib.sha256();n=total=0
    for p in sorted((x for x in pathlib.Path(OUT if out is None else out).glob('*.json') if x.is_file()),key=lambda x:x.name):
        b=(p.stem+'\n'+json.dumps(json.loads(p.read_text()),sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode();h.update(b);n+=1;total+=len(b)
    return {'sha256':h.hexdigest(),'bytes':total,'n':n}
def console(name,data):
    with open('/dev/console','w') as f: print('FTK8S_DATA:'+json.dumps({name:data},separators=(',',':'),allow_nan=False),file=f,flush=True)
PROMPT_SHA256=hashlib.sha256(json.dumps(PROMPT,separators=(',',':')).encode()).hexdigest()
def compact(x):
    """Long prompts only: replace an embedded copy of the designated prompt by a sha256 reference.
    20261128T14xxZ-long512u: 512-id prompts repeated in ~14 records pushed ~190 KB through the EC2 console and
    5-9 records were lost between get-console-output polls (digest mismatch). Short prompts are left unchanged."""
    if len(PROMPT)<=16: return x
    if isinstance(x,dict): return {k:compact(v) for k,v in x.items()}
    if isinstance(x,list):
        if len(x)>=len(PROMPT) and x[:len(PROMPT)]==PROMPT: return {'prompt_ref':PROMPT_SHA256,'prompt_n':len(PROMPT),'tail':x[len(PROMPT):]}
        return [compact(v) for v in x]
    return x
def record(name,data):
    data=compact(data)
    with (OUT/(name+'.json')).open('x') as f:
        json.dump(data,f,allow_nan=False); f.flush(); os.fsync(f.fileno())
    fd=os.open(OUT,os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)
    console(name,data)
def kub(*args,data=None,timeout=15):
    return subprocess.run(K+list(args),input=None if data is None else json.dumps(data),text=True,capture_output=True,check=True,timeout=timeout).stdout

def ones(rows,kind):
    a=[r for r in rows if r['event']==kind];need(len(a)==1,'missing/duplicate '+kind);return a[0]

def observed_pod(name):return json.loads(kub('get','pod',name,'-o','json'))
def identity(obj,name,role):
    m=obj['metadata'];s=obj['status'];uid=m['uid'];cs=s['containerStatuses']; labels=m['labels']
    need(obj['kind']=='Pod' and m['namespace']==NS and m['name']==name and str(uuid.UUID(uid))==uid and not m.get('deletionTimestamp') and labels['ft-run']==RUN and labels['ft-role']==role and not m.get('ownerReferences') and s['phase']=='Running' and len(cs)==1 and cs[0]['name']==role and cs[0]['ready'] is True and cs[0]['restartCount']==0 and cs[0]['imageID'] and any(c['type']=='Ready' and c['status']=='True' for c in s['conditions']), 'pod identity/readiness')
    return {'name':name,'uid':uid,'image':cs[0]['imageID'],'ip':s['podIP'],'role':role}
class PrivateAPI(http.client.HTTPConnection):
    def connect(self):
        self.sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM);self.sock.settimeout(2);self.sock.connect(str(OUT/'api.sock'))
def delete_once(arm,a,ids,deadline):
    need(arm in ('recompute','restore') and ids==REF[:4] and len(ids)==4,'fault target')
    prev='healthy' if arm=='recompute' else 'recompute';need(json.loads((OUT/(prev+'-acceptance.json')).read_text())['pass'] is True,'previous gate')
    need(a['name']=='decode-a-'+arm and identity(observed_pod(a['name']),a['name'],'decode-a')==a,'stale target')
    opts={'apiVersion':'v1','kind':'DeleteOptions','gracePeriodSeconds':0,'preconditions':{'uid':a['uid']},'propagationPolicy':'Background'}
    with closing(PrivateAPI('localhost',timeout=2)) as api:
        api.connect(); record(arm+'-delete-reservation',{'name':a['name'],'uid':a['uid'],'image':a['image'],'committed':ids});need(time.time_ns()<deadline,'fault budget expired');sent=time.time_ns();api.request('DELETE','/api/v1/namespaces/'+NS+'/pods/'+a['name'],json.dumps(opts),{'Content-Type':'application/json'});r=api.getresponse();need(r.status in (200,202),'delete rejected');v=json.loads(r.read(65537));m=v.get('metadata') if v.get('kind')=='Pod' else v.get('details');need(m and m['uid']==a['uid'] and m['name']==a['name'],'unbound response');record(arm+'-delete-receipt',{'uid':a['uid'],'name':a['name'],'status':r.status,'delete_sent_unix_ns':sent});return sent

IDLE_ROLES=('decode-a','decode-b','coordinator')
def release_idle_pods(gate='overhead-acceptance',wait_s=90,sleep=time.sleep,clock=time.monotonic):
    """Memory cleanup between stages. NOT a designated fault.

    Deletes every Pod of this run that exists at call time (finished calibration/overhead Pods, or the
    leftover recompute replay worker and per-arm coordinators), each with a UID precondition, then waits
    until all are gone. Refuses unless <gate>.json passed and every Pod belongs to this run.
    Designated fault deletions (decode-a-recompute, decode-a-restore) are already gone and are not
    re-targeted; they are counted only in <arm>-delete-receipt."""
    need(RUN and NS,'run config not loaded')
    need(gate in ('overhead-acceptance','recompute-acceptance','restore-acceptance'),'unknown release gate')
    need(json.loads((OUT/(gate+'.json')).read_text())['pass'] is True,'gate before cleanup')
    pods=json.loads(kub('get','pods','-l',f'ft-run={RUN}','-o','json'))['items']
    allp=json.loads(kub('get','pods','-o','json'))['items']
    need(len(allp)==len(pods),'foreign pod in run namespace')
    targets=[]
    for p in pods:
        m=p['metadata'];role=m['labels'].get('ft-role');name=m['name']
        need(role in IDLE_ROLES and m['namespace']==NS and not m.get('ownerReferences'),'unexpected pod '+name)
        need(name not in ('decode-a-recompute','decode-a-restore') and not name.startswith('decode-a-c0-'),'designated fault target still present: '+name)
        targets.append({'name':name,'uid':m['uid'],'role':role})
    targets.sort(key=lambda t:t['name'])
    record('idle-pod-release-reservation-'+gate.split('-')[0],{'designated_fault':False,'gate':gate,'count':len(targets),'pods':targets})
    out=[]
    with closing(PrivateAPI('localhost',timeout=2)) as api:
        api.connect()
        for t in targets:
            opts={'apiVersion':'v1','kind':'DeleteOptions','gracePeriodSeconds':0,'preconditions':{'uid':t['uid']},'propagationPolicy':'Background'}
            api.request('DELETE',f"/api/v1/namespaces/{NS}/pods/{t['name']}",json.dumps(opts),{'Content-Type':'application/json'});r=api.getresponse();body=r.read(65537)
            need(r.status in (200,202),'idle delete rejected: '+t['name']);v=json.loads(body);m=v.get('metadata') if v.get('kind')=='Pod' else v.get('details')
            need(m and m['uid']==t['uid'] and m['name']==t['name'],'unbound idle delete response')
            out.append(dict(t,status=r.status,delete_sent_unix_ns=time.time_ns()))
    end=clock()+wait_s
    while clock()<end:
        left=json.loads(kub('get','pods','-l',f'ft-run={RUN}','-o','json'))['items']
        if not left:break
        sleep(1)
    need(not json.loads(kub('get','pods','-l',f'ft-run={RUN}','-o','json'))['items'],'idle pods not gone')
    record('idle-pod-release-'+gate.split('-')[0],{'designated_fault':False,'gate':gate,'count':len(out),'pods':out,'gone_unix_ns':time.time_ns()})
    return out

def fault_receipt(arm,a,sent,container_id,gone_unix_ns):
    """Final fault receipt. delete_sent_unix_ns = time.time_ns() taken immediately before the DELETE was written."""
    status=json.loads((OUT/(arm+'-delete-receipt.json')).read_text())['status']
    record(arm+'-fault-receipt',{'pod_uid':a['uid'],'name':a['name'],'delete_sent_unix_ns':sent,'status':status,'gone_unix_ns':gone_unix_ns,'container_id':container_id})

def run_request(arm,origin,barrier=None):
    need(REF is not None,'reference not calibrated');need((arm=='healthy')==(barrier is None),'barrier mode');body={'model':SPEC['model'],'prompt':PROMPT,'max_tokens':20,'temperature':0,'n':1,'stream':True};record(arm+'-request',{'connections':1,'start_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()})
    start_ns=time.time_ns()
    try:
        with HTTPTransport().stream(origin,body,STREAM_TIMEOUT_S) as response:r=observe_stream(response,PROMPT,20,barrier)
    except Exception as e:
        # No completed observer receipt. Never infer an empty stream from a callback error.
        record(arm+'-stream',{'match':False,'first_divergence':None,'protocol':'failed','reason':type(e).__name__});raise
    r['request_unix_ns']=start_ns;ids=r['token_ids']
    record(arm+'-token-times',{'token_unix_ns':r['token_unix_ns'],'request_unix_ns':start_ns,'done_unix_ns':r['done_unix_ns']})
    diff=next(({'index':i,'expected':x,'actual':y} for i,(x,y) in enumerate(zip_longest(REF,ids)) if x!=y),None);match=diff is None and r['contract_satisfied'] and r['finish_count']==r['done_count']==1
    record(arm+'-stream',{'match':match,'first_divergence':diff,'ids':ids,'finish':r['finish_count'],'done':r['done_count'],'response_id':r['response_id'],'protocol':r['outcome']});need(match,'stream/reference');return r
