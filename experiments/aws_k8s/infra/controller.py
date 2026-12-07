#!/usr/bin/env python3
"""Parent-only controller for ONE bounded AWS experiment run.

    controller.py --run-dir RESULTS/<run> {status,pack,run,cleanup,inventory}

All state (state.json, package.tgz, operation.lock, temporary --cli-input-json
files) lives in <run-dir>/infra/; evidence in <run-dir>/evidence and <run-dir>/raw.
<run-dir>/run-bounds.json is written before the run and strictly read-only to this program.
No AWS client is invoked at import, pack, status, or test.
"""
import argparse, base64, configparser, contextlib, datetime, fcntl, gzip, hashlib, io, json, math, os, pathlib, re, signal, stat, subprocess, sys, tarfile, tempfile, time, uuid
from urllib.parse import urlsplit
BUCKET_VISIBLE_TRIES, BUCKET_VISIBLE_WAIT_S = 8, 3
P=pathlib.Path
HERE=P(__file__).resolve().parent  # code directory: never used for state
E=os.environ.get  # account-specific values come from the environment (see .env.example)
REGION=E('AWS_REGION','eu-north-1'); ACCOUNT=E('AWS_ACCOUNT_ID',''); PROFILE=E('AWS_PROFILE','default'); AMI=E('FT_AMI_ID',''); SUB=E('FT_SUBNET_ID',''); VPC=E('FT_VPC_ID',''); KEY='package.tgz'
import shutil; AWS=P(E('AWS_CLI') or shutil.which('aws') or '/usr/local/bin/aws'); LIMIT=160*1024*1024
RESULTS_ROOT=HERE.parents[2]/'results'
ALLOWED_TYPES=('m7i-flex.large','c7i-flex.large'); DEFAULT_TYPE='m7i-flex.large'
RUN_RX=r'ft-llm-k8s-[0-9]{8}t[0-9]{4}z'
HEX=r'[0-9a-f]{64}'
def arn_rx(run_id): return rf'arn:aws:cloudformation:{REGION}:{ACCOUNT}:stack/{run_id}/[0-9a-f]{{8}}(?:-[0-9a-f]{{4}}){{3}}-[0-9a-f]{{12}}'
class Guard(ValueError): pass
def need(v,reason):
 if not v: raise Guard(reason)
def stamp(s):
 need(isinstance(s,str),'bad-timestamp')
 try: d=datetime.datetime.fromisoformat(s[:-1]+'+00:00' if s.endswith('Z') else s)
 except ValueError: raise Guard('bad-timestamp') from None
 need(d.tzinfo is not None and d.utcoffset()==datetime.timedelta(0),'timestamp-not-utc'); return int(d.timestamp())
def digest(b): return hashlib.sha256(b).hexdigest()
def utc_iso(t): return datetime.datetime.fromtimestamp(t,datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

class Bounds:
 """Validated, immutable view of <run-dir>/run-bounds.json."""
 def __init__(self,path):
  path=P(path); need(path.is_file() and not path.is_symlink(),'missing-run-bounds'); raw=path.read_bytes(); self.path=path; self.sha256=digest(raw)
  try: j=json.loads(raw)
  except ValueError: raise Guard('run-bounds-not-json') from None
  need(isinstance(j,dict),'run-bounds-not-object')
  isint=lambda v: type(v)==int
  self.run_id=j.get('run_id'); need(isinstance(self.run_id,str) and re.fullmatch(RUN_RX,self.run_id),'bad-run-id')
  need(j.get('region')==REGION,'bad-region')
  self.instance_type=j.get('instance_type',DEFAULT_TYPE); need(self.instance_type in ALLOWED_TYPES,'bad-instance-type')
  self.max_ec2=j.get('max_ec2'); need(isint(self.max_ec2) and self.max_ec2==1,'bad-max-ec2')
  self.max_usd=j.get('max_usd'); need(type(self.max_usd) in (int,float) and 0<self.max_usd<=5,'bad-max-usd')
  self.max_faults=j.get('max_faults'); need(isint(self.max_faults) and 0<=self.max_faults<=24,'bad-max-faults')  # each run's bounds set its own value
  self.start,self.clean,self.hard=stamp(j.get('start_utc')),stamp(j.get('cleanup_by_utc')),stamp(j.get('hard_stop_utc'))
  need(self.clean>self.start,'cleanup-before-start'); need(self.hard-self.start<=3600,'window-over-3600s'); need(self.hard-self.clean>=900,'cleanup-margin-under-900s')
  self.arn=arn_rx(self.run_id)
def load_bounds(run_dir): return Bounds(P(run_dir)/'run-bounds.json')
def resolve_run_dir(arg,root=RESULTS_ROOT):
 """Run dir must be a real (non-symlink, no symlinked component) directory under results root."""
 p=P(os.path.abspath(arg)); need(not P(arg).is_symlink() and p.is_dir(),'bad-run-dir'); real=p.resolve(); rr=root.resolve()
 need(real==p and rr in real.parents,'run-dir-outside-results'); return real
def ensure_infra(run_dir):
 d=run_dir/'infra'; need(not d.is_symlink(),'infra-is-symlink'); d.mkdir(mode=0o700,exist_ok=True); need(d.is_dir(),'bad-infra-dir'); return d
def ensure_dir(d):
 need(not d.is_symlink(),'dir-is-symlink'); d.mkdir(mode=0o700,exist_ok=True); return d

# --- redaction -------------------------------------------------------------
_URL=re.compile(r'https?://\S+'); _SIG=re.compile(r'X-Amz-[A-Za-z]+=\S+'); _KID=re.compile(r'(?:AKIA|ASIA)[A-Z0-9]{16}'); _B64=re.compile(r'(?<![A-Za-z0-9/+])[A-Za-z0-9/+]{40}(?![A-Za-z0-9/+])')
def redact(s,secrets=False):
 """Strip URLs, X-Amz-* params and AKIA/ASIA key IDs; secrets=True also strips 40-char base64 blobs."""
 s=_URL.sub('[url]',s); s=_SIG.sub('[sig]',s); s=_KID.sub('[keyid]',s)
 return _B64.sub('[secret]',s) if secrets else s
def excerpt(msg,limit=300):
 msg=re.sub(r'\s+',' ',redact(msg[:20000],True)); return ''.join(ch for ch in msg if ch.isprintable()).strip()[:limit]
def redact_json(v):
 if isinstance(v,str): return redact(v)
 if isinstance(v,list): return [redact_json(x) for x in v]
 if isinstance(v,dict): return {redact(k):redact_json(x) for k,x in v.items()}
 return v

def minutes(now,b):
 n=int((b.clean-now-180)//60); need(b.start<=now and n>=2,'outside-create-window'); return n
def syncdir(d):
 fd=os.open(d,os.O_RDONLY)
 try: os.fsync(fd)
 finally: os.close(fd)
def atomic(d,name,data):
 t=d/('.'+name+'.tmp'); f=t.open('wb'); os.chmod(t,0o600)
 with f: f.write(data); f.flush(); os.fsync(f.fileno())
 os.replace(t,d/name); syncdir(d)
def store_json(d,n,x): atomic(d,n,(json.dumps(x,sort_keys=True,indent=2)+'\n').encode())
def append_lines(path,text):
 fd=os.open(path,os.O_WRONLY|os.O_APPEND|os.O_CREAT,0o600)
 with os.fdopen(fd,'ab') as f: f.write(text.encode()); f.flush(); os.fsync(f.fileno())
def pack(folder,sha,out):
 folder=P(folder).resolve(); need(folder.is_dir() and not (out/'state.json').exists() and re.fullmatch(HEX,sha),'invalid-pack-input'); entries=[]; total=0; elf=[]; paths=set()
 need(all((folder/f).is_file() and not (folder/f).is_symlink() and (folder/f).stat().st_size>0 for f in ('run.sh','trials.py')),'missing-trial-inputs')
 buf=io.BytesIO()
 with gzip.GzipFile(fileobj=buf,mode='wb',mtime=0,compresslevel=5) as gz, tarfile.open(fileobj=gz,mode='w|',format=tarfile.USTAR_FORMAT) as t:
  for path in sorted(folder.rglob('*')):
   rel=path.relative_to(folder); need(all(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,90}|__init__\.py|__main__\.py',s) for s in rel.parts) and len(str(rel))<90,'unsafe-package-path'); mode=path.lstat().st_mode
   need(not any(s in ('__pycache__','node_modules','work','private','credentials') or s.endswith(('.pem','.key','.pyc','.p12','.kubeconfig')) for s in rel.parts),'unwanted-package-file');
   if stat.S_ISDIR(mode): continue
   need(stat.S_ISREG(mode) and path.stat().st_nlink==1 and len(entries)<512,'unsafe-package-member'); total+=path.stat().st_size; need(total<=LIMIT,'oversize-package'); data=path.read_bytes(); need(len(data)==path.stat().st_size and len(data)<=LIMIT,'changed-package-member'); h=digest(data); exe=bool(mode&0o111); n=str(rel); paths.add(n)
   if data.startswith(b'\x7fELF') and data[4:6]==b'\x02\x01' and data[18:20]==b'\x3e\x00' and h==sha and exe: elf.append(n)
   if data[:4]!=b'\x7fELF': need(not re.search(rb'-----BEGIN (?:[A-Z0-9 ]* )?PRIVATE KEY-----|X-Amz-Signature=[a-fA-F0-9]{64}|(?:AKIA|ASIA)[A-Z0-9]{16}',data),'secret-like-package-content')
   x=tarfile.TarInfo('bundle/'+n); x.size=len(data); x.mode=0o755 if exe else 0o644; t.addfile(x,io.BytesIO(data)); entries.append({'path':n,'sha256':h,'size':len(data)})
 need('run.sh' in paths and any(x.endswith('.py') for x in paths) and len(elf)==1,'missing-entry-python-or-trusted-amd64-coordinator'); payload=buf.getvalue(); need(len(payload)<=LIMIT,'oversize-compressed'); r={'bytes':len(payload),'sha256':digest(payload),'coordinator':elf[0],'coordinator_sha256':sha,'files':entries}; atomic(out,'package.tgz',payload); store_json(out,'package.json',r); return r

def template(sha,n,b):
 need(re.fullmatch(HEX,sha) and 2<=n<=45,'invalid-template'); script='''#!/bin/bash
set +x
set -euo pipefail
umask 077
exec >/dev/null 2>&1
stage=boot
mark(){ printf 'FTINFRA_%s\\n' "$1" >/dev/console; }
trap 'rc=$?; if [ "$rc" != 0 ]; then mark "FAIL:$stage:$rc"; fi' EXIT
mark START
mkdir -m 700 /var/tmp/ft-delivery
cd /var/tmp/ft-delivery
stage=download
curl -q --fail --silent --proto '=https' --max-time 100 --config - --output package.tgz <<'URL_EOF'
url = "__LINK__"
URL_EOF
stage=hash
printf '%s  package.tgz\\n' '__SHA__' | sha256sum -c -
stage=unpack
tar --no-same-owner -xzf package.tgz
rm -f package.tgz
cd bundle
mark READY
stage=workload
left=$((__END__ - $(date -u +%s)))
[ "$left" -gt 0 ]
timeout --kill-after=5 "$left" /bin/bash ./run.sh
mark DONE
'''.replace('__SHA__',sha).replace('__END__',str(b.clean-180)); before,after=script.split('__LINK__'); tags=[{'Key':'FtRun','Value':b.run_id}]; return {'AWSTemplateFormatVersion':'2010-09-09','Parameters':{'Delivery':{'Type':'String','NoEcho':True}},'Resources':{'EgressOnly':{'Type':'AWS::EC2::SecurityGroup','Properties':{'GroupDescription':'One bounded outbound-only experiment','VpcId':VPC,'Tags':tags,'SecurityGroupEgress':[{'IpProtocol':'tcp','FromPort':i,'ToPort':i,'CidrIp':'0.0.0.0/0'} for i in (80,443)]}},'Worker':{'Type':'AWS::EC2::Instance','CreationPolicy':{'ResourceSignal':{'Count':1,'Timeout':f'PT{n}M'}},'Properties':{'ImageId':AMI,'InstanceType':b.instance_type,'Tags':tags,'PropagateTagsToVolumeOnCreation':True,'BlockDeviceMappings':[{'DeviceName':'/dev/xvda','Ebs':{'VolumeType':'gp3','VolumeSize':16,'Encrypted':True,'DeleteOnTermination':True}}],'NetworkInterfaces':[{'DeviceIndex':'0','SubnetId':SUB,'AssociatePublicIpAddress':True,'DeleteOnTermination':True,'GroupSet':[{'Ref':'EgressOnly'}]}],'UserData':{'Fn::Base64':{'Fn::Join':['',[before,{'Ref':'Delivery'},after]]}}}}}}
STAGE=r'(?:preflight|runtime|kubernetes|model|image|experiment|complete|dependencies|weights|healthy|recompute|restore|overhead|calibrate|c0|u0)'; MARK=re.compile(rf'FTINFRA_(?:START|READY|DONE|FAIL:(?:boot|download|hash|unpack|workload):[0-9]{{1,3}})|FTK8S_STAGE:{STAGE}|FTK8S_ERROR:{STAGE}:[0-9]{{1,3}}:[0-9]{{1,5}}')
def unpack_console(data):
 if not isinstance(data,str) or len(data)>1024*1024: return ''
 if 'FTINFRA_' not in data and 'FTK8S_' not in data:
  try: return base64.b64decode(data.strip(),validate=True).decode(errors='replace')
  except ValueError: return ''
 return data
def console(data): return [line.strip() for line in unpack_console(data).splitlines() if MARK.fullmatch(line.strip())]
EVENT=re.compile(r'(?:healthy|recompute|restore)-(?:request|delete-reservation|delete-receipt|stream|acceptance|audit|workers|identity|worker-a|worker-b|worker-traces|coordinator|pods|fault-receipt|recovery-observation|token-times)|healthy-path-observation|overhead-acceptance|reference-calibration|idle-pod-release(?:-reservation)?-(?:overhead|recompute|restore)|(?:c0|u0)-\d\d-(?:identity|delete-reservation|delete-receipt|fault-receipt|first-attempt|retry|acceptance|worker-a|worker-b)|decode-b-(?:c0|u0)-\d\d-release|(?:c0|u0)-summary|overhead-worker-trace|metrics-inputs|evidence-digest|(?:cluster|images|runtime|terminal|summary|preflight|node|identities)')
SAFE_KEYS=set('path designated_fault pods connections match first_divergence index expected actual ids status committed uid image name done finish response_id protocol start_utc pass passed epoch position reason accepted result events outcome kind upstream_uid pod_uid pod_name id event event_type tokens token_ids prompt_token_ids committed_ids prefix_ids generated_ids prompt_ids output_ids epoch_from epoch_to role model arm device image_id imageID import_tokens restored_tokens pending_tokens fence_count attempts final saved_tokens computed_tokens verified count fault effective error_code actual_ids expected_ids reference_match delete_sent_unix_ns gone_unix_ns token_unix_ns first_replacement_unix_ns ttft_s e2e_s tokens_per_s mode i checkpoint_bytes publish_unix_ns import_unix_ns restore_s recompute_s sha256 bytes n prompt_ref prompt_n tail samples_per_path sample_ids sample_paths deterministic coordinator_response_ids'.split()); ENUM=set('overhead direct coordinator coordinator_noaudit complete completed completed_stream length stop ok success healthy recompute restore cpu decode-a decode-b A B attempt_started attempt_failed fence dispatch accepted final final_complete length_finish stream_complete contract_satisfied EOF failed passed'.split()); SAFE_STR=re.compile(r'(?:cmpl-)?[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|cmpl-[a-f0-9]{16,64}|(?:containerd://)?sha256:[0-9a-f]{64}|[a-f0-9]{64}|\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|\+00:00)|Qwen/Qwen3-0\.6B|decode-[ab](?:-[a-z0-9]{5,10}){0,2}')
DROP=object()
def safe_value(v,depth=0,key=''):
 """Allowlist filter. ints: 32-bit, or 64-bit for *_ns keys; floats: finite and only for *_s keys."""
 if depth>5:return DROP
 if v is None or type(v)==bool:return v
 if type(v)==int:
  lim=2**63 if key.endswith('_ns') else 2**31
  return v if -lim<=v<lim else DROP
 if type(v)==float: return v if key.endswith('_s') and math.isfinite(v) else DROP
 if isinstance(v,str):return v if v in ENUM or SAFE_STR.fullmatch(v) else DROP
 if isinstance(v,dict):return {k:w for k,z in v.items() if k in SAFE_KEYS and (w:=safe_value(z,depth+1,k)) is not DROP}
 if isinstance(v,list) and len(v)<=128:
  a=[safe_value(z,depth+1,key) for z in v];return a if all(x is not DROP for x in a) else DROP
 return DROP
def unique(pairs):
 d={}
 for k,v in pairs:
  if k in d:raise ValueError('duplicate-key')
  d[k]=v
 return d
def nonfinite(_):raise ValueError('non-finite')
def evidence(data):
 for line in unpack_console(data).splitlines():
  if line.startswith('FTK8S_DATA:') and len(line)<=32000:
   try:r=json.loads(line[len('FTK8S_DATA:'):],object_pairs_hook=unique,parse_constant=nonfinite)
   except (ValueError,RecursionError):continue
   if isinstance(r,dict) and len(r)==1:
    k=next(iter(r))
    if EVENT.fullmatch(k) and isinstance(r[k],dict):yield k,safe_value(r[k])
def raw_data_lines(data):
 """Every FTK8S_DATA record (no allowlist), redacted, as compact one-line JSON; unparsable lines are wrapped."""
 for line in unpack_console(data).splitlines():
  if not line.startswith('FTK8S_DATA:'): continue
  body=line[len('FTK8S_DATA:'):]
  try: r=redact_json(json.loads(body,object_pairs_hook=unique,parse_constant=nonfinite))
  except (ValueError,RecursionError): r={'unparsed':redact(body)[:32000]}
  yield json.dumps(r,sort_keys=True,separators=(',',':'))
def merge_text(old,new):
 """Append-only merge of overlapping console windows: returns old+suffix (never rewrites old)."""
 if not new or new in old: return old
 if not old or new.startswith(old): return new
 head=new[:64]; i=old.find(head,max(0,len(old)-len(new)))
 while i!=-1:
  if new.startswith(old[i:]): return old+new[len(old)-i:]
  i=old.find(head,i+1)
 return old+'\n[ftctl-discontinuity]\n'+new

class Store:
 def __init__(self,d):
  self.dir=d; p=d/'state.json'; self.d=json.loads(p.read_text()) if p.exists() else {'spent':[],'ack':[],'ids':{},'markers':[]}
 def save(self): store_json(self.dir,'state.json',self.d)
 def reserve(self,k): need(k not in self.d['spent'],'mutation-spent'); self.d['spent'].append(k); self.save()
 def ack(self,k): self.d['ack'].append(k); self.save()
 def ids(self,k,vals,rx):
  valid={x for x in vals if isinstance(x,str) and re.fullmatch(rx,x)}; old=set(self.d['ids'].get(k,[])); new=sorted(old|valid); need(len(new)<=1,'multiple-owned-'+k)
  if new!=sorted(old): self.d['ids'][k]=new; self.save()
class CloudError(Exception):
 def __init__(self,service,op,code,absent=False,detail=''): self.code=code; self.absent=absent; self.detail=excerpt(detail); super().__init__(service+':'+op+':'+code)
class Aws:
 """Thin wrapper over the prior AWS CLI. Payloads go through a 0600 temp file in the infra dir
 (--cli-input-json file://<path>); AWS CLI v2 rejects /dev/stdin and '-' with ParamValidation.
 profile/env_extra/extra_args/config_path are TEST SEAMS; production passes none of them."""
 def __init__(self,infra,profile=PROFILE,env_extra=None,extra_args=(),config_path=None):
  need(AWS.is_file(),'missing-prior-aws-cli'); cfg=configparser.RawConfigParser(); cfg.read(config_path or P.home()/'.aws/config'); need(not cfg.has_section('plugins') and all(k!='cli_history' or v.strip().lower()=='disabled' for section in cfg.sections() for k,v in cfg.items(section)),'unsafe-cli-history-or-plugins')
  self.infra=P(infra); self.profile=profile; self.env_extra=dict(env_extra or {}); self.extra_args=list(extra_args)
 def environ(self):
  env={k:v for k,v in os.environ.items() if k in ('HOME','PATH','LANG','LC_ALL','TMPDIR')}; env.update(AWS_MAX_ATTEMPTS='1',AWS_RETRY_MODE='standard',AWS_EC2_METADATA_DISABLED='true',AWS_IGNORE_CONFIGURED_ENDPOINT_URLS='true',AWS_CLI_AUTO_PROMPT='off',AWS_PAGER=''); env.update(self.env_extra); return env
 def command(self,service,op,args=(),input_path=None):
  cmd=[str(AWS)]+(['--profile',self.profile] if self.profile else [])+['--region',REGION,'--output','json','--no-cli-pager','--cli-connect-timeout','4','--cli-read-timeout','12',*self.extra_args]
  if service=='s3' and op=='presign': cmd+=['--endpoint-url',f'https://s3.{REGION}.amazonaws.com']
  cmd+=[service,op,*args]
  if input_path is not None: cmd+=['--cli-input-json','file://'+str(input_path)]
  return cmd
 def call(self,service,op,args=(),payload=None,text=False):
  path=None
  try:
   if payload is not None:
    fd,path=tempfile.mkstemp(dir=self.infra,prefix='.input-')
    with os.fdopen(fd,'w',encoding='utf-8') as f: f.write(json.dumps(payload))
   try: r=subprocess.run(self.command(service,op,args,path),stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=25,env=self.environ())
   except subprocess.TimeoutExpired: raise CloudError(service,op,'TransportUnknown',detail='timeout') from None
   except OSError as e: raise CloudError(service,op,'TransportUnknown',detail=type(e).__name__) from None
  finally:
   if path:
    with contextlib.suppress(FileNotFoundError): os.unlink(path)
  if r.returncode:
   msg=r.stderr.decode(errors='replace'); found=re.search(r'An error occurred \(([A-Za-z0-9.]{1,64})\)',msg); code=found[1] if found else 'CliError'; absent=code in ('404','NoSuchBucket','NoSuchKey','NotFound') or (service=='cloudformation' and code=='ValidationError' and 'does not exist' in msg); raise CloudError(service,op,code,absent,msg)
  if text: return r.stdout.decode().strip()
  return json.loads(r.stdout or b'{}')

BLOCK=('BlockPublicAcls','IgnorePublicAcls','BlockPublicPolicy','RestrictPublicBuckets'); IDRX={'instance':r'i-[0-9a-f]{17}','sg':r'sg-[0-9a-f]{17}','vol':r'vol-[0-9a-f]{17}','eni':r'eni-[0-9a-f]{17}'}
FORWARD,TEARDOWN,READBACK='forward','teardown','readback'
LIVE_STATES=['pending','running','shutting-down','stopping','stopped']
class Control:
 """Clock semantics (checked before EVERY cloud call, see call()):
   FORWARD  (identity/stage/create/observe/discover): refused unless start<=now, now+30<hard_stop AND now<cleanup_by.
   TEARDOWN (delete-stack/object/bucket): always allowed, also after cleanup_by and after hard stop
            (leaving billable resources behind is worse than deleting late); only issued by cleanup().
   READBACK (inventory, sts, describe/head/list/get-console-output during cleanup/inventory/final capture): always allowed.
 cleanup() stops its retry loop at hard_stop-12s (one pass is always made, so a manual cleanup after hard stop still works)."""
 def __init__(self,st,aws,bounds,now=time.time,sleep=time.sleep):
  self.st=st; self.d=st.d; self.aws=aws; self.b=bounds; self.now=now; self.sleep=sleep; self.mode='run'; self.run_dir=st.dir.parent; self._console=None; self._seen=None
 @property
 def RUN(self): return self.b.run_id
 def verify_bounds(self):
  need(self.d.get('bounds_sha256')==self.b.sha256 and digest(self.b.path.read_bytes())==self.b.sha256,'run-bounds-changed')
 def initialize(self):
  minutes(self.now(),self.b); need('owner' not in self.d,'attempt-already-reserved'); p=self.st.dir; r=json.loads((p/'package.json').read_text()); need(0<(p/KEY).stat().st_size==r['bytes']<=LIMIT and digest((p/KEY).read_bytes())==r['sha256'],'package-mismatch'); token=uuid.uuid4().hex; self.d.update(owner=token,bucket='ftk8s-'+token,sha256=r['sha256'],size=r['bytes'],stack_name=self.RUN,bounds_sha256=self.b.sha256,clean=False); self.st.save()
 def call(self,s,o,args=(),p=None,text=False,kind=None):
  if kind is None: kind=READBACK if self.mode in ('cleanup','inventory') else FORWARD
  if kind==FORWARD:
   now=self.now(); need(now+30 < self.b.hard,'hard-stop'); need(now<self.b.clean,'after-cleanup-by'); need(now>=self.b.start,'before-start')
  return self.aws.call(s,o,args,p,text)
 def maybe(self,s,o,p,kind=None):
  try:return self.call(s,o,p=p,kind=kind)
  except CloudError as e:
   if e.absent:return None
   raise
 def write(self,action,s,o,p=None,args=(),destructive=False):
  if not destructive: minutes(self.now(),self.b)
  self.st.reserve(action)
  try:r=self.call(s,o,args,p,kind=TEARDOWN if destructive else FORWARD)
  except CloudError as e:
   if e.code in ('AccessDenied','AccessDeniedException','ValidationError','UnauthorizedOperation','InsufficientCapabilitiesException','InvalidParameterValue','InvalidRequest','BucketAlreadyExists','BucketAlreadyOwnedByYou','AlreadyExistsException','PreconditionFailed','ParamValidation'):
    self.d.setdefault('rejected',[]).append(action);self.st.save()
   raise
  self.st.ack(action);return r
 @property
 def b_(self):return {'Bucket':self.d['bucket'],'ExpectedBucketOwner':ACCOUNT}
 @property
 def obj(self):return {**self.b_,'Key':KEY}
 def identity(self,kind=None):need(self.call('sts','get-caller-identity',kind=kind).get('Account')==ACCOUNT,'wrong-account')
 def stack(self,allow_unowned=False):
  r=self.maybe('cloudformation','describe-stacks',{'StackName':self.d.get('arn',self.RUN)});
  if r is None:return None
  one=r['Stacks'];need(len(one)==1,'stack-count'); z=one[0];
  if allow_unowned: return z['StackStatus']
  arn=z['StackId'];need(re.fullmatch(self.b.arn,arn) and z['StackName']==self.RUN and {'Key':'FtOwner','Value':self.d['owner']} in z['Tags'] and self.d.get('arn',arn)==arn,'unowned-stack');self.d['arn']=arn; self.d['stack_status']=z['StackStatus'];self.st.save();return z['StackStatus']
 def newobj_visible(self):
  # S3 can answer head-object 404 briefly after a successful put-object into a brand-new bucket (seen
  # 20261128T1224Z). Same bounded wait as newbucket_visible; size/SSE/checksum checks unchanged.
  for i in range(BUCKET_VISIBLE_TRIES):
   if self.objinfo():return True
   if i<BUCKET_VISIBLE_TRIES-1:self.sleep(BUCKET_VISIBLE_WAIT_S)
  return False
 def newbucket_visible(self):
  # S3 can answer head-bucket 404 briefly after a successful create-bucket (seen 20261126T0800Z).
  # Bounded wait (BUCKET_VISIBLE_TRIES x BUCKET_VISIBLE_WAIT_S); ownership/region checks unchanged.
  for i in range(BUCKET_VISIBLE_TRIES):
   if self.ownbucket():return True
   if i<BUCKET_VISIBLE_TRIES-1:self.sleep(BUCKET_VISIBLE_WAIT_S)
  return False
 def ownbucket(self):
  r=self.maybe('s3api','head-bucket',self.b_)
  if r is None:return False
  need(r.get('BucketRegion',REGION)==REGION and {'Key':'FtOwner','Value':self.d['owner']} in self.call('s3api','get-bucket-tagging',p=self.b_)['TagSet'],'unowned-bucket');return True
 def objinfo(self):
  r=self.maybe('s3api','head-object',{**self.obj,'ChecksumMode':'ENABLED'});
  if r is None:return False
  need(r.get('ContentLength')==self.d['size'] and r.get('ServerSideEncryption')=='AES256' and r.get('ChecksumSHA256')==self.chksum,'object-mismatch');return True
 @property
 def chksum(self):return base64.b64encode(bytes.fromhex(self.d['sha256'])).decode()
 def stage(self):
  self.identity();need(self.stack(True) is None,'existing-stack');need(self.maybe('s3api','head-bucket',self.b_) is None,'existing-bucket');
  self.write('bucket','s3api','create-bucket',{'Bucket':self.d['bucket'],'ObjectOwnership':'BucketOwnerEnforced','CreateBucketConfiguration':{'LocationConstraint':REGION,'Tags':[{'Key':'FtOwner','Value':self.d['owner']}]}});need(self.newbucket_visible(),'missing-new-bucket');
  need(self.call('s3api','get-public-access-block',p=self.b_)['PublicAccessBlockConfiguration']==dict.fromkeys(BLOCK,True),'bucket-public-block');rules=self.call('s3api','get-bucket-encryption',p=self.b_)['ServerSideEncryptionConfiguration']['Rules'];need(any(x.get('ApplyServerSideEncryptionByDefault',{}).get('SSEAlgorithm')=='AES256' for x in rules),'bucket-encryption');need(self.call('s3api','get-bucket-ownership-controls',p=self.b_)['OwnershipControls']['Rules']==[{'ObjectOwnership':'BucketOwnerEnforced'}],'bucket-acls');need(not self.call('s3api','get-bucket-versioning',p=self.b_).get('Status'),'bucket-versioning'); self.write('upload','s3api','put-object',args=['--bucket',self.d['bucket'],'--key',KEY,'--body',str(self.st.dir/KEY),'--if-none-match','*','--server-side-encryption','AES256','--checksum-sha256',self.chksum,'--expected-bucket-owner',ACCOUNT]);need(self.newobj_visible(),'missing-upload')
 def create(self):
  url=self.call('s3','presign',['s3://'+self.d['bucket']+'/'+KEY,'--expires-in','600'],text=True); z=urlsplit(url); need(len(url)<=4096 and z.scheme=='https' and (z.netloc,z.path) in {(f's3.{REGION}.amazonaws.com','/'+self.d['bucket']+'/'+KEY),(self.d['bucket']+f'.s3.{REGION}.amazonaws.com','/'+KEY)} and 'X-Amz-Signature=' in z.query and not re.search(r'[\x00-\x20"\\\x7f]',url),'unexpected-presign-shape'); n=minutes(self.now(),self.b); t=template(self.d['sha256'],n,self.b); req={'StackName':self.RUN,'TemplateBody':json.dumps(t,separators=(',',':')),'Parameters':[{'ParameterKey':'Delivery','ParameterValue':url}],'OnFailure':'DELETE','TimeoutInMinutes':n,'ClientRequestToken':self.d['owner'],'Tags':[{'Key':'FtOwner','Value':self.d['owner']}],'EnableTerminationProtection':False};r=self.write('create','cloudformation','create-stack',req);arn=r['StackId'];need(re.fullmatch(self.b.arn,arn),'invalid-create-receipt');self.d.update(arn=arn,timeout_minutes=n);self.st.save()
 def discover(self):
  r=self.call('cloudformation','describe-stack-events',p={'StackName':self.d['arn']});items=r['StackEvents'];
  for k,logical,kind in [('instance','Worker','AWS::EC2::Instance'),('sg','EgressOnly','AWS::EC2::SecurityGroup')]:self.st.ids(k,[x.get('PhysicalResourceId') for x in items if x['LogicalResourceId']==logical and x['ResourceType']==kind],IDRX[k]);
 def inventory(self,closing):
  ids=self.d['ids']; items={}; active=[]
  def read(op,key,f,vals): return self.call('ec2',op,p={'Filters':[{'Name':f,'Values':vals}]})[key]
  for rs in [read('describe-instances','Reservations','tag:aws:cloudformation:stack-id',[self.d['arn']])] + ([read('describe-instances','Reservations','instance-id',ids['instance'])] if 'instance' in ids else []):
   for r in rs:
    for i in r['Instances']:
     self.st.ids('instance',[i['InstanceId']],IDRX['instance']);self.st.ids('vol',[b.get('Ebs',{}).get('VolumeId') for b in i.get('BlockDeviceMappings',[])],IDRX['vol']);self.st.ids('eni',[b.get('NetworkInterfaceId') for b in i.get('NetworkInterfaces',[])],IDRX['eni']);
     if i['State']['Name']!='terminated':active.append(i['InstanceId'])
  if not closing:return
  items['instance']=len(set(active));
  for k,op,root,idkey,selector in [('sg','describe-security-groups','SecurityGroups','GroupId','group-id'),('vol','describe-volumes','Volumes','VolumeId','volume-id'),('eni','describe-network-interfaces','NetworkInterfaces','NetworkInterfaceId','network-interface-id')]:
   filters=[]
   if k in ids:filters.append((selector,ids[k]))
   if k!='eni':filters.append(('tag:FtRun',[self.RUN]))
   if k=='eni' and 'sg' in ids:filters.append(('group-id',ids['sg']))
   if k in ('vol','eni') and 'instance' in ids:filters.append(('attachment.instance-id',ids['instance']))
   found={x[idkey] for f,vals in filters for x in read(op,root,f,vals)}; self.st.ids(k,found,IDRX[k]);items[k]=len(found)
  self.d['final_inventory_counts']=items;self.st.save();return all(v==0 for v in items.values())
 def cloud_inventory(self,label):
  """Read-only snapshot -> <run>/evidence/cloud-inventory-<label>.json. Returns the dict; 'zero_run_owned' is the verdict."""
  k=READBACK; acct=self.call('sts','get-caller-identity',kind=k).get('Account'); need(acct==ACCOUNT,'wrong-account'); ids=self.d.get('ids',{}); tag={'FtRun':self.RUN}
  live=[]; owned_i=set()
  for rs in self.call('ec2','describe-instances',p={'Filters':[{'Name':'instance-state-name','Values':LIVE_STATES}]},kind=k)['Reservations']:
   for i in rs['Instances']:
    t=[x.get('Value') for x in i.get('Tags',[]) if x.get('Key')=='FtRun']; own=self.RUN in t or i['InstanceId'] in ids.get('instance',[])
    live.append({'id':i['InstanceId'],'type':i.get('InstanceType'),'state':i['State']['Name'],'FtRun':t[0] if t else None,'run_owned':own})
    if own: owned_i.add(i['InstanceId'])
  res={}
  for name,op,root,idkey,selector in [('volumes','describe-volumes','Volumes','VolumeId','volume-id'),('security_groups','describe-security-groups','SecurityGroups','GroupId','group-id'),('network_interfaces','describe-network-interfaces','NetworkInterfaces','NetworkInterfaceId','network-interface-id')]:
   short={'volumes':'vol','security_groups':'sg','network_interfaces':'eni'}[name]; filters=[('tag:FtRun',[self.RUN])]
   if short in ids: filters.append((selector,ids[short]))
   if short=='eni' and 'sg' in ids: filters.append(('group-id',ids['sg']))
   res[name]=sorted({x[idkey] for f,vals in filters for x in self.call('ec2',op,p={'Filters':[{'Name':f,'Values':vals}]},kind=k)[root]})
  r=self.maybe('cloudformation','describe-stacks',{'StackName':self.RUN},kind=k); status='absent' if r is None else r['Stacks'][0]['StackStatus']
  bucket=None
  if 'owner' in self.d: bucket={'name':'ftk8s-'+self.d['owner'],'exists':self.maybe('s3api','head-bucket',{'Bucket':'ftk8s-'+self.d['owner'],'ExpectedBucketOwner':ACCOUNT},kind=k) is not None}
  zero=not owned_i and not any(res.values()) and status in ('absent','DELETE_COMPLETE') and not (bucket and bucket['exists'])
  out={'label':label,'timestamp_utc':utc_iso(self.now()),'run_id':self.RUN,'region':REGION,'caller_account':acct,'instances_non_terminated':live,'run_owned_instance_ids':sorted(owned_i),'run_owned':res,'stack':{'name':self.RUN,'status':status},'bucket':bucket,'zero_run_owned':zero}
  store_json(ensure_dir(self.run_dir/'evidence'),f'cloud-inventory-{label}.json',out); return out
 def observe(self):
  while self.now()<self.b.clean-180:
   status=self.stack();need(status in ('CREATE_IN_PROGRESS','CREATE_COMPLETE'),'stack-not-creating'); self.discover();self.inventory(False); ids=self.d['ids'];
   if ids.get('instance'):
    r=self.call('ec2','get-console-output',p={'InstanceId':ids['instance'][0],'Latest':True}); data=r.get('Output') or ''; self.capture(data); marks=self.d['markers'];
    if any(x.startswith('FTINFRA_FAIL:') or x.startswith('FTK8S_ERROR:') for x in marks):return False
    if self.d.get('guest_evidence_conflict'):return False
    if 'FTINFRA_DONE' in marks:return True
   self.sleep(5)
  return False
 def final_console(self):
  """Last readback of the console (Latest True and False) before teardown; failures are recorded, never raised."""
  ids=self.d.get('ids',{})
  if not ids.get('instance'):return
  for latest in (True,False):
   try:self.capture((self.call('ec2','get-console-output',p={'InstanceId':ids['instance'][0],'Latest':latest},kind=READBACK).get('Output')) or '')
   except Exception as e:self.error('console_final_error',e)
 def preserve(self,data):
  """Append-only raw evidence: <run>/raw/console.log (deduplicated window merge) and raw/guest-data.jsonl (all FTK8S_DATA, redacted)."""
  raw=ensure_dir(self.run_dir/'raw'); text=redact(unpack_console(data)); lp=raw/'console.log'
  if self._console is None:self._console=lp.read_text(errors='replace') if lp.exists() else ''
  merged=merge_text(self._console,text)
  if merged!=self._console:
   assert merged.startswith(self._console); append_lines(lp,merged[len(self._console):]); self._console=merged
  gp=raw/'guest-data.jsonl'
  if self._seen is None:self._seen=set(gp.read_text().splitlines()) if gp.exists() else set()
  new=[x for x in raw_data_lines(data) if x not in self._seen]
  if new:append_lines(gp,''.join(x+'\n' for x in new));self._seen.update(new)
 def capture(self,data):
  self.preserve(data); records=self.d.setdefault('guest_data',{});
  for k,v in evidence(data):
   if k in records and records[k]!=v:self.d['guest_evidence_conflict']=True
   else:records[k]=v
  for x in console(data):
   if x not in self.d['markers']:self.d['markers'].append(x)
  self.st.save()
 def dropbucket(self):
  if 'bucket' not in self.d['spent'] or 'bucket' in self.d.get('rejected',[]):return True
  if not self.ownbucket():return 'bucket' in self.d['ack'] or 'dropbucket' in self.d['spent']
  need(not self.call('s3api','get-bucket-versioning',p=self.b_).get('Status'),'bucket-versioning');exists=self.objinfo(); keys=[x['Key'] for x in self.call('s3api','list-objects-v2',p=self.b_).get('Contents',[])];need(all(x==KEY for x in keys),'unexpected-bucket-content');
  if exists and 'dropobj' not in self.d['spent']:self.write('dropobj','s3api','delete-object',self.obj,destructive=True)
  if self.objinfo():return False
  if 'dropbucket' not in self.d['spent']:self.write('dropbucket','s3api','delete-bucket',self.b_,destructive=True)
  return not self.ownbucket()
 def dropstack(self):
  if 'create' not in self.d['spent'] or 'create' in self.d.get('rejected',[]):return True
  status=self.stack();
  if status is None and self.d.get('stack_status')!='DELETE_COMPLETE':return False
  if status is not None:
   self.discover()
   if status not in ('DELETE_COMPLETE','DELETE_IN_PROGRESS'):
    try:self.inventory(False)
    finally:
     if 'delete' not in self.d['spent']:self.write('delete','cloudformation','delete-stack',{'StackName':self.d['arn'],'ClientRequestToken':self.d['owner']+'-delete'},destructive=True)
    return False
   if status!='DELETE_COMPLETE':return False
  empty=self.inventory(True); ids=self.d['ids']; self.d['exact_attached_ids_verified']=bool(ids.get('instance') and ids.get('vol') and ids.get('eni') and ids.get('sg') and empty);self.st.save();return self.d['exact_attached_ids_verified']
 def error(self,where,e):
  msg=str(e) if type(e) in (Guard,CloudError) else type(e).__name__;self.d[where]=msg
  if type(e) is CloudError and e.detail:self.d[where+'_detail']=e.detail
  self.st.save()
 def preflight(self):
  """Inventory before staging; refuses (fail closed) if any run-owned resource already exists."""
  need(self.cloud_inventory('preflight')['zero_run_owned'],'preflight-run-owned-resources-exist')
 def cleanup(self):
  prev=self.mode; self.mode='cleanup'
  try:
   self.verify_bounds(); self.identity(); s=b=False
   while True:
    if not s:
     try:s=self.dropstack()
     except Exception as e:self.error('stack_cleanup_error',e)
    if not b:
     try:b=self.dropbucket()
     except Exception as e:self.error('staging_cleanup_error',e)
    self.d.update(stack_absent=s,staging_absent=b,clean=s and b);self.st.save()
    if s and b:break
    if self.now()+12>=self.b.hard:break
    self.sleep(4)
   try:zero=self.cloud_inventory('final')['zero_run_owned']
   except Exception as e:self.error('final_inventory_error',e);zero=False
   self.d['final_inventory_zero']=zero;self.d['clean']=bool(s and b and zero);self.st.save();return self.d['clean']
  finally:self.mode=prev
 def run(self):
  self.verify_bounds(); done=False
  try:self.preflight();self.stage();self.create();done=self.observe()
  except (Exception,KeyboardInterrupt) as e:self.error('run_error',e)
  finally:
   self.d['guest_done']=done;self.st.save()
   try:self.final_console()
   except (Exception,KeyboardInterrupt) as e:self.error('console_final_error',e)
   clean=self.cleanup()
  return done and clean

def usage_main(argv=None):
 os.umask(0o077); a=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.RawDescriptionHelpFormatter); a.add_argument('--run-dir',required=True,type=P); s=a.add_subparsers(dest='cmd',required=True)
 s.add_parser('status'); p=s.add_parser('pack');p.add_argument('directory',type=P);p.add_argument('--coordinator-sha256',required=True)
 s.add_parser('run').add_argument('--parent-authorized',required=True,action='store_true'); s.add_parser('cleanup').add_argument('--parent-authorized',required=True,action='store_true')
 i=s.add_parser('inventory'); i.add_argument('--parent-authorized',required=True,action='store_true'); i.add_argument('--label',choices=('preflight','final','manual'),default='manual')
 return a.parse_args(argv)
def main(argv=None,root=RESULTS_ROOT):
 v=usage_main(argv); run=resolve_run_dir(v.run_dir,root)
 if v.cmd=='status':
  infra=run/'infra';print(json.dumps(Store(infra).d if infra.is_dir() else {},indent=2));return 0
 infra=ensure_infra(run)
 with (infra/'operation.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  if v.cmd=='pack':
   r=pack(v.directory,v.coordinator_sha256,infra);print(json.dumps({k:r[k] for k in ('sha256','bytes','coordinator','coordinator_sha256')}));return 0
  need(re.fullmatch(r'[0-9]{12}',ACCOUNT) and (v.cmd!='run' or (AMI and SUB and VPC)),'set AWS_ACCOUNT_ID, FT_AMI_ID, FT_SUBNET_ID and FT_VPC_ID (see .env.example)')
  bounds=load_bounds(run); st=Store(infra); ctl=Control(st,Aws(infra),bounds)
  if v.cmd=='run':
   ctl.initialize()
   def stop(sig,frame):raise KeyboardInterrupt()
   signal.signal(signal.SIGTERM,stop);ok=ctl.run()
  elif v.cmd=='cleanup':
   need('owner' in st.d and re.fullmatch('[0-9a-f]{32}',st.d['owner']) and st.d['bucket']=='ftk8s-'+st.d['owner'] and st.d['stack_name']==bounds.run_id and ('arn' not in st.d or re.fullmatch(bounds.arn,st.d['arn'])),'no-bound-reservation');ok=ctl.cleanup()
  else:
   if 'owner' in st.d:ctl.verify_bounds()
   ctl.mode='inventory';ok=ctl.cloud_inventory(v.label)['zero_run_owned']
   if not ok:print('INVENTORY: run-owned resources exist (see evidence file)',file=sys.stderr)
   print(json.dumps({'label':v.label,'zero_run_owned':ok}));return 0 if ok else 2
  print(json.dumps({k:st.d.get(k) for k in ['guest_done','clean','stack_absent','staging_absent','final_inventory_zero','arn','run_error','run_error_detail','stack_cleanup_error','staging_cleanup_error','final_inventory_error']}))
  if st.d.get('final_inventory_zero') is False:print('FINAL INVENTORY FAILED: run-owned resources may remain (see evidence/cloud-inventory-final.json)',file=sys.stderr)
  return 0 if ok else 2
if __name__=='__main__':
 try:sys.exit(main())
 except (Exception,KeyboardInterrupt) as e:print('Controller stopped:',str(e) if type(e) in (Guard,CloudError) else type(e).__name__,file=sys.stderr);sys.exit(2)
