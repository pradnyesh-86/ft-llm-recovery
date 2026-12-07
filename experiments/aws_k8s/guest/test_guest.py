import io,json,pathlib,sys,unittest
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent))
from kvprotect.real_recovery_smoke import observe_stream
class Barrier(unittest.TestCase):
 def run_frames(self, chunks):
  class Wire:
   def read1(self,n):return next(it,b'')
  it=iter(chunks);seen=[];r=observe_stream(Wire(),[7],20,seen.append);return seen,r
 def frame(self,ids,finish=None):
  f={'id':'cmpl-00000000-0000-4000-8000-000000000000','object':'text_completion','choices':[{'index':0,'token_ids':ids,'finish_reason':finish}]}
  if finish:f['usage']={'prompt_tokens':1,'completion_tokens':4,'total_tokens':5}
  return ('data: '+json.dumps(f)+'\n\n').encode()
 def test_exact(self):self.assertEqual(self.run_frames([self.frame([1,2]),self.frame([3,4])])[0],[[1,2,3,4]])
 def test_overrun(self):self.assertEqual(self.run_frames([self.frame([1,2,3,4])+self.frame([5])])[0],[])
 def test_partial_finish(self):self.assertEqual(self.run_frames([self.frame([1,2,3,4])+b'data: '])[0],[])
 def test_terminal(self):
  seen,r=self.run_frames([self.frame([1,2,3,4])+self.frame([],'stop')+b'data: [DONE]\n\n']);self.assertEqual(seen,[]);self.assertFalse(r['contract_satisfied'])
import ast,contextlib,hashlib,http.server,os,socketserver,subprocess,tempfile,threading,time
from unittest.mock import patch
import client,trials
P=pathlib.Path(__file__).resolve().parent;OLD=P.parents[2]/'results/aws-k8s-20261123T1027Z'
HISTORICAL=unittest.skipUnless(OLD.is_dir(),'needs historical run evidence under results/aws-k8s-20261123T1027Z (not in this repository)')
# Fixture run parameters (formerly hard-coded in client.py). Tests that need RUN/NS install them explicitly.
CFG={'run_id':'aws-k8s-20261124t1430z','namespace':'llm-recovery-real','reference_sha256':client.reference_digest()}
client.apply_config(CFG)
# Historical fixtures were produced against the pinned (Mac) reference; install it as the calibrated
# reference for fixture tests ONLY. Production sets client.REF via trials.calibrate().
client._reset_reference_for_tests(client.PINNED_REF)
class Artifacts(unittest.TestCase):
 @HISTORICAL
 def test_bundle(self):
  b=P;exe=b/'coordinator-linux-amd64'
  want=trials.SHA
  if not exe.exists():exe=OLD/'coordinator/coordinator-linux-amd64';want='553183709472025712e8209d4c166a7150799efbe0ae5268d47629feee15f8d1'  # source tree: historical f0c45c7 fixture binary; in a bundle: the injected pinned binary must equal trials.SHA
  header=exe.read_bytes();self.assertEqual(header[:6],b'\x7fELF\x02\x01');self.assertEqual(header[18:20],b'\x3e\x00');self.assertEqual(hashlib.sha256(header).hexdigest(),want);self.assertTrue(os.access(exe,os.X_OK));self.assertTrue(os.access(b/'run.sh',os.X_OK));self.assertEqual({f.name for f in (b/'image').iterdir()},{'service.py','Dockerfile'});self.assertEqual(hashlib.sha256((b/'client-reference.json').read_bytes()).hexdigest(),hashlib.sha256((OLD/'bundle/client-reference.json').read_bytes()).hexdigest());self.assertEqual(len(client.REF),20)
  for f in b.rglob('*.py'):ast.parse(f.read_text(),filename=str(f),feature_version=(3,9))
  for f in b.glob('*.sh'):subprocess.run(['bash','-n',str(f)],check=True)
 @HISTORICAL
 def test_healthy_audit(self):
  d=OLD/'worker/verified';wire=json.loads((d/'control.json').read_text());rs=trials.rows(d/'audit.jsonl');trials.healthy_audit(rs,wire,{'uid':'healthy'});rs[1]['pod_uid']='other';self.assertRaises(RuntimeError,trials.healthy_audit,rs,wire,{'uid':'healthy'})
 @HISTORICAL
 def test_worker_historical_fixtures(self):
  for arm in ('recompute','restore'):
   d=OLD/'worker'/('verified' if arm=='recompute' else 'coordinator-handoff');a=trials.rows(d/'source.log');b=trials.rows(d/('replay.log' if arm=='recompute' else 'restore.log'));m=json.loads((d/'checkpoints/offline-case/manifest.json').read_text());run=client.RUN+'-'+arm
   # Only the new run binding and source request ordinal are adapted in these fixtures.
   for r in a+b:r['run_id']=run
   for r in a:
    if r['event']=='request':r['ordinal']=2 if arm=='recompute' else 1
   m['run_id']=run;args=(arm,a,b,m,{'uid':a[0]['pod_uid']},{'uid':b[0]['pod_uid']});self.assertEqual(trials.validate_worker(*args)['restored_tokens'],13 if arm=='restore' else 0);trials.ones(b,'first_forward')['cached_before']=99;self.assertRaises(RuntimeError,trials.validate_worker,*args)
 @HISTORICAL
 def test_timeout_not_a_fault(self):
  d=OLD/'worker/coordinator-handoff';v=trials.verify_audit(d/'audit.jsonl',json.loads((d/'observed.json').read_text()),client.PROMPT,20,'source','restore');self.assertTrue(v['mechanism_trace_valid']);rs=trials.rows(d/'audit.jsonl');self.assertRaises(RuntimeError,trials.validate_fault,v,rs,0);failure=trials.ones(rs,'attempt_failed');failure['reason']='upstream_stream';trials.validate_fault(v,rs,failure['time_unix_nano']-1);self.assertRaises(RuntimeError,trials.validate_fault,v,rs,failure['time_unix_nano']+1)
class Guard(unittest.TestCase):
 def test_single_spend_and_preconditions(self):
  uid='11111111-2222-4333-8444-555555555555';calls=[]
  class Handler(http.server.BaseHTTPRequestHandler):
   def log_message(self,*args):pass
   def do_DELETE(self):
    body=json.loads(self.rfile.read(int(self.headers['Content-Length'])));calls.append((self.path,body));self.send_response(200);self.end_headers();self.wfile.write(json.dumps({'kind':'Pod','metadata':{'uid':uid,'name':self.path.rsplit('/',1)[1]}}).encode())
  with tempfile.TemporaryDirectory() as tmp,patch.object(client,'console'):
   out=pathlib.Path(tmp);(out/'healthy-acceptance.json').write_text('{"pass":true}');sock=out/'api.sock';server=socketserver.UnixStreamServer(str(sock),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
   try:
    for arm in ('recompute','restore'):
     name='decode-a-'+arm;role='decode-a';obj={'kind':'Pod','metadata':{'name':name,'namespace':client.NS,'uid':uid,'labels':{'ft-run':client.RUN,'ft-role':role}},'status':{'podIP':'10.42.0.2','phase':'Running','conditions':[{'type':'Ready','status':'True'}],'containerStatuses':[{'name':role,'ready':True,'restartCount':0,'imageID':'sha256:'+'f'*64}]}};a=client.identity(obj,name,role);args=(arm,a,client.REF[:4],time.time_ns()+10**10)
     with patch.object(client,'OUT',out),patch.object(client,'observed_pod',return_value=obj):
      if arm=='restore':
       with self.assertRaises(FileNotFoundError):client.delete_once(*args)
       (out/'recompute-acceptance.json').write_text('{"pass":true}')
      with self.assertRaises(RuntimeError):client.delete_once(arm,dict(a,uid='22222222-2222-4333-8444-555555555555'),client.REF[:4],args[-1])
      client.delete_once(*args)
      with self.assertRaises(FileExistsError):client.delete_once(*args)
    self.assertEqual(len(calls),2)
    for path,body in calls:self.assertEqual(body['preconditions'],{'uid':uid});self.assertEqual(body['gracePeriodSeconds'],0);self.assertTrue(path.startswith('/api/v1/namespaces/'+client.NS+'/pods/decode-a-'))
   finally:server.shutdown();thread.join(2);server.server_close()

# ---------------------------------------------------------------------------------------------
# Tests for the metric records. Everything below is SYNTHETIC (fakes) unless it names a
# historical fixture from results/aws-k8s-20261123T1027Z; nothing here touches AWS/k8s/network.
# ---------------------------------------------------------------------------------------------
import overhead
sys.path.insert(0,str(P.parent))
import metrics
def worker_frame(i,tok,finish=None,prompt=None):
 c={'index':0,'text':'x','token_ids':[tok],'finish_reason':finish}
 if i==0:c['prompt_token_ids']=prompt
 return ('data: '+json.dumps({'id':'cmpl-00000000-0000-4000-8000-0000000000%02d'%0,'object':'text_completion','created':1,'model':client.SPEC['model'],'choices':[c]})+'\n\n').encode()
def worker_stream(ids=None,prompt=None,finish=True,done=True):
 ids=list(client.REF if ids is None else ids);prompt=client.PROMPT if prompt is None else prompt
 out=[worker_frame(i,t,('length' if finish and i==len(ids)-1 else None),prompt) for i,t in enumerate(ids)]
 if done:out.append(b'data: [DONE]\n\n')
 return out
class Wire:
 def __init__(self,chunks):self.it=iter(chunks)
 def read1(self,n):return next(self.it,b'')
class Timestamps(unittest.TestCase):
 def frame(self,ids,finish=None):return Barrier.frame(None,ids,finish)
 def test_per_token_stamps_do_not_change_validation(self):
  clock=iter(range(1000,2000,10))
  with patch('kvprotect.real_recovery_smoke.time.time_ns',lambda:next(clock)):
   chunks=[self.frame([1,2]),self.frame([3,4]),self.frame([],'stop')+b'data: [DONE]\n\n'];seen=[]
   r=observe_stream(Wire(chunks),[7],20,seen.append)
  self.assertEqual(seen,[[1,2,3,4]]);self.assertEqual(r['token_ids'],[1,2,3,4]);self.assertEqual(r['token_unix_ns'],[1000,1000,1010,1010]);self.assertEqual(r['done_unix_ns'],1020)
  self.assertTrue(r['contract_satisfied']);self.assertEqual((r['finish_count'],r['done_count']),(1,1))  # validation outcome unchanged by stamping
 def test_barrier_overrun_still_rejected_and_stamps_stay_aligned(self):
  seen=[];r=observe_stream(Wire([self.frame([1,2,3,4])+self.frame([5])]),[7],20,seen.append);self.assertEqual(seen,[]);self.assertEqual(len(r['token_unix_ns']),len(r['token_ids']))
class RunConfig(unittest.TestCase):
 def tearDown(self):client.apply_config(CFG)
 def write(self,tmp,obj,raw=None):
  p=pathlib.Path(tmp)/'run-config.json';p.write_text(raw if raw is not None else json.dumps(obj));return p
 def test_valid_installs_ns_run_and_kubectl_namespace(self):
  with tempfile.TemporaryDirectory() as t:
   cfg=dict(CFG,namespace='ft-20261124t1430z');client.load_config(self.write(t,cfg));self.assertEqual((client.NS,client.RUN),('ft-20261124t1430z','aws-k8s-20261124t1430z'));self.assertEqual(client.K[-2:],['-n','ft-20261124t1430z'])
 def test_refuses_missing_and_invalid(self):
  with tempfile.TemporaryDirectory() as t:
   self.assertRaises(RuntimeError,client.load_config,pathlib.Path(t)/'run-config.json')
   bad=[dict(CFG,namespace='llm-recovery'),dict(CFG,namespace='default'),dict(CFG,namespace='kube-system'),dict(CFG,namespace='Bad_NS'),dict(CFG,reference_sha256='0'*64),dict(CFG,reference_sha256='x'),dict(CFG,run_id='UPPER'),dict(CFG,extra=1),{k:v for k,v in CFG.items() if k!='run_id'},[1]]
   for b in bad:
    with self.subTest(cfg=b),self.assertRaises(RuntimeError):client.load_config(self.write(t,b))
   self.assertRaises(RuntimeError,client.load_config,self.write(t,None,'{"run_id":"aws-k8s-20261124t1430z","run_id":"aws-k8s-20261124t1430z"}'))
   self.assertRaises(RuntimeError,client.load_config,self.write(t,None,'not json'))
 def test_reference_digest_matches_bundle_builder_definition(self):
  self.assertEqual(client.reference_digest(),hashlib.sha256(json.dumps(client.REF).encode()).hexdigest())
class Records(unittest.TestCase):
 def test_fault_receipt_fields(self):
  with tempfile.TemporaryDirectory() as t,patch.object(client,'console') as con:
   out=pathlib.Path(t);(out/'restore-delete-receipt.json').write_text('{"uid":"u","name":"decode-a-restore","status":202}')
   with patch.object(client,'OUT',out):client.fault_receipt('restore',{'uid':'u','name':'decode-a-restore'},123,'containerd://'+'a'*64,456);got=json.loads((out/'restore-fault-receipt.json').read_text())
  self.assertEqual(got,{'pod_uid':'u','name':'decode-a-restore','delete_sent_unix_ns':123,'status':202,'gone_unix_ns':456,'container_id':'containerd://'+'a'*64});con.assert_called_once()
 @HISTORICAL
 def test_recovery_observation_and_kv_cost_on_historical_trace(self):
  d=OLD/'worker/coordinator-handoff';rs=trials.rows(d/'audit.jsonl');a={'uid':'source'};b={'uid':'restore'}
  o=trials.recovery_observation(rs,a,b,1795430257000000000)
  self.assertEqual((o['epoch_from'],o['epoch_to'],o['fence_count'],o['attempt_failed_reason'],o['old_uid'],o['replacement_uid']),(1,2,1,'attempt_timeout','source','restore'))
  self.assertEqual((o['first_replacement_unix_ns'],o['accepted_initial'],o['accepted_replacement'],o['accepted_total']),(1795430259135497000,4,16,20))
  self.assertRaises(RuntimeError,trials.recovery_observation,rs,a,b,1795430259135497000)  # replacement token not after the fault
  self.assertRaises(RuntimeError,trials.recovery_observation,rs,a,{'uid':'other'},0)
  m=json.loads((d/'checkpoints/offline-case/manifest.json').read_text());kv=trials.kv_cost('restore',trials.rows(d/'source.log'),trials.rows(d/'restore.log'),m)
  self.assertEqual(kv['checkpoint_bytes'],1495160);self.assertAlmostEqual(kv['restore_s'],1.320988,6);self.assertAlmostEqual(kv['retention_s'],4.462292,6);self.assertAlmostEqual(kv['retention_byte_seconds'],1495160*4.462292,3);self.assertIsNone(kv['recompute_s'])
  d=OLD/'worker/verified';kv=trials.kv_cost('recompute',trials.rows(d/'source.log'),trials.rows(d/'replay.log'),None)
  self.assertEqual((kv['checkpoint_bytes'],kv['retention_byte_seconds'],kv['recomputed_positions']),(0,0,13));self.assertAlmostEqual(kv['recompute_s'],4.266577,6);self.assertIsNone(kv['restore_s'])
 def test_finalize_writes_metrics_inputs_then_digest_that_host_can_recompute(self):
  with tempfile.TemporaryDirectory() as t:
   out=pathlib.Path(t);lines=[]
   with patch.object(client,'OUT',out),patch.object(trials,'OUT',out),patch.object(client,'console',lambda n,d:lines.append(json.dumps({n:d}))):
    client.record('a-record',{'x':1,'y':[2,3]});client.record('terminal',{'pass':False});trials.finalize({'arms':{},'overhead':None},False)
   self.assertTrue((out/'metrics-inputs.json').exists());self.assertEqual(json.loads((out/'metrics-inputs.json').read_text())['complete'],False)
   recs={};[recs.update(json.loads(l)) for l in lines];dg=recs.pop('evidence-digest');self.assertEqual(dg,metrics.digest_of_records(recs));self.assertEqual(dg['n'],3)
class OverheadStage(unittest.TestCase):
 def obs(self,chunks):return overhead.observe_direct(Wire(chunks),client.PROMPT,20)
 def test_direct_parser_accepts_worker_stream_and_stamps(self):
  r=self.obs(worker_stream());self.assertTrue(r['contract_satisfied']);self.assertEqual((r['token_ids'],r['finish_count'],r['done_count']),(client.REF,1,1));self.assertEqual(len(r['token_unix_ns']),20);self.assertIsNotNone(r['done_unix_ns'])
 def test_direct_parser_rejects_protocol_violations(self):
  ok=worker_stream()
  for name,chunks in {'no DONE':worker_stream(done=False),'no finish':worker_stream(finish=False),'frame after finish':ok[:-1]+[worker_frame(20,5)]+ok[-1:],'wrong prompt echo':worker_stream(prompt=[1]),'double DONE':ok+[b'data: [DONE]\n\n'],'over budget':worker_stream(ids=list(client.REF)+[1])}.items():
   r=self.obs(chunks);self.assertFalse(r['contract_satisfied'] and r['finish_count']==r['done_count']==1 and r['token_ids']==client.REF,name)
 def raw(self,ids=None,start=1000,step=10**8):
  ids=list(client.REF if ids is None else ids);return {'token_ids':ids,'token_unix_ns':[start+step*(i+1) for i in range(len(ids))],'done_unix_ns':start+step*(len(ids)+1),'request_unix_ns':start,'finish_count':1,'done_count':1,'contract_satisfied':True,'outcome':'complete','response_id':'cmpl-00000000-0000-4000-8000-000000000000'}
 def test_row_math_and_mismatch(self):
  row=overhead.make_row('direct',0,self.raw(),client.REF);self.assertEqual((row['path'],row['i'],row['match']),('direct',0,True));self.assertAlmostEqual(row['ttft_s'],0.1,6);self.assertAlmostEqual(row['e2e_s'],2.1,6);self.assertAlmostEqual(row['tokens_per_s'],20/2.1,5)
  bad=list(client.REF);bad[7]+=1;self.assertFalse(overhead.make_row('direct',0,self.raw(bad),client.REF)['match'])
  r=self.raw();r['finish_count']=2;self.assertFalse(overhead.make_row('coordinator',0,r,client.REF)['match'])
  r=self.raw();r['done_count']=0;self.assertFalse(overhead.make_row('coordinator',0,r,client.REF)['match'])
 def test_order_warmup_discard_and_counts(self):
  calls=[];sleeps=[]
  def req(path,origin):calls.append((path,origin));return self.raw()
  res=overhead.run_stage({'direct':'D','coordinator':'C','coordinator_noaudit':'N'},req,client.REF,n=5,pause=.5,sleep=sleeps.append)
  trio=[('direct','D'),('coordinator','C'),('coordinator_noaudit','N')]
  self.assertEqual(calls,trio+[x for _ in range(5) for x in trio]);self.assertEqual(len(calls),18);self.assertEqual(len(sleeps),18)
  self.assertEqual([(r['path'],r['i']) for r in res['rows']],[(p,i) for i in range(5) for p in overhead.PATHS]);self.assertEqual([r['i'] for r in res['warmup']],[-1,-1,-1]);self.assertTrue(all(r['match'] for r in res['rows']+res['warmup']))
 def test_any_mismatch_fails_stage_and_keeps_partial_rows(self):
  n=[0]
  def req(path,origin):
   n[0]+=1;bad=list(client.REF)
   if n[0]==6:bad[0]+=1
   return self.raw(bad)
  with self.assertRaises(RuntimeError) as c:overhead.run_stage({'direct':'D','coordinator':'C','coordinator_noaudit':'N'},req,client.REF,sleep=lambda s:None)
  self.assertEqual(n[0],6);self.assertEqual(len(c.exception.partial['rows']),3);self.assertFalse(c.exception.partial['rows'][-1]['match'])
 def test_request_bodies(self):
  self.assertTrue(overhead.request_body('direct','m',[1],20)['return_token_ids']);self.assertNotIn('return_token_ids',overhead.request_body('coordinator','m',[1],20))
 def test_stream_once_uses_right_parser_over_fake_transport(self):
  class T:
   def __init__(s,chunks):s.chunks=chunks
   def __call__(s):return s
   def stream(s,origin,body,timeout):
    import contextlib
    seen.append(body);return contextlib.nullcontext(Wire(s.chunks))
  seen=[];r=overhead.stream_once('direct','http://10.0.0.1:8000',client.SPEC,transport=T(worker_stream()));self.assertEqual(r['token_ids'],client.REF);self.assertIn('request_unix_ns',r);self.assertTrue(seen[0]['return_token_ids'])
 # --- synthetic coordinator audit + worker trace for verify_overhead (SYNTHETIC; shaped like the real events)
 def audit_rows(self,uid,n,tamper=None):
  rs=[];seq=0;ids=[]
  for k in range(n):
   rid='cmpl-00000000-0000-4000-8000-%012d'%k;ids.append(rid);base=dict(logical_id=rid,schema_version=1)
   def add(ev,**kw):
    nonlocal seq;seq+=1;rs.append(dict(base,seq=seq,time_unix_nano=10**18+seq,event=ev,**kw))
   add('request',accepted_count=0);add('upstream_request',pod_uid=uid,incarnation=1,epoch=1,prompt_ids=client.PROMPT,remaining_budget=20,accepted_count=0);add('upstream_response',pod_uid=uid,incarnation=1,epoch=1,accepted_count=0)
   for p,t in enumerate(client.REF):add('accepted',pod_uid=uid,incarnation=1,epoch=1,token_ids=[t],position=p,accepted_count=p+1,**({'finish':'length'} if p==19 else {}))
   add('final',pod_uid=uid,incarnation=1,epoch=1,accepted_count=20,result='complete')
  if tamper=='fence':rs.insert(5,dict(rs[5],event='fence'))
  return rs,ids
 def worker_events(self,uid,n,tamper=None):
  ev=[]
  for k in range(n):
   ev+=[{'event':'request','pod_uid':uid,'upstream_prompt':client.PROMPT,'budget':20,'effective_mode':'healthy'},{'event':'complete','pod_uid':uid,'generated_ids':list(client.REF)}]
  if tamper=='rejected':ev.append({'event':'rejected','pod_uid':uid})
  return ev
 def test_verify_overhead_pass_and_fail_closed(self):
  uid='11111111-2222-4333-8444-555555555555'
  with tempfile.TemporaryDirectory() as t:
   def write(rs):p=pathlib.Path(t)/'audit';p.write_text(''.join(json.dumps(r)+'\n' for r in rs));return p
   rs,ids=self.audit_rows(uid,7);ok=trials.verify_overhead({'uid':uid,'name':'w'},write(rs),ids,20,self.worker_events(uid,20));self.assertEqual(ok,{'requests':20,'coordinator_requests':7,'worker_completes':20})
   a={'uid':uid,'name':'w'}
   fr,fids=self.audit_rows(uid,7,'fence');self.assertRaises(RuntimeError,trials.verify_overhead,a,write(fr),fids,20,self.worker_events(uid,20))
   self.assertRaises(RuntimeError,trials.verify_overhead,a,write(rs),ids,20,self.worker_events(uid,20,'rejected'))
   self.assertRaises(RuntimeError,trials.verify_overhead,a,write(rs),ids,12,self.worker_events(uid,19))
   self.assertRaises(RuntimeError,trials.verify_overhead,a,write(rs[:-1]),ids,20,self.worker_events(uid,20))
   self.assertRaises(RuntimeError,trials.verify_overhead,a,write(rs),ids[:-1],20,self.worker_events(uid,20))
 def test_noaudit_coordinator_omits_audit_flag_only(self):
  src=pathlib.Path(trials.__file__).read_text();i=src.index('def coordinator(');j=src.index('\ndef ',i+5);body=src[i:j]
  self.assertIn("if audit else",body);self.assertIn("coordinator('overhead-noaudit',a,b,audit=False)",src);self.assertEqual(overhead.PATHS,('direct','coordinator','coordinator_noaudit'))
 def test_overhead_stage_pod_never_deleted(self):
  src=pathlib.Path(trials.__file__).read_text();i=src.index('def overhead_stage');j=src.index('def finalize');self.assertNotIn('delete',src[i:j].lower().replace('pod_deletions',''))

class IdleRelease(unittest.TestCase):
 """SYNTHETIC: fake API socket + fake kubectl. Non-designated cleanup before overhead."""
 def pod(self,name,role,uid,run=None):
  return {'kind':'Pod','metadata':{'name':name,'namespace':client.NS,'uid':uid,'labels':{'ft-run':run or client.RUN,'ft-role':role}}}
 def run_release(self,pods,extra=(),restore_pass=True,gate='recompute-acceptance'):
  calls=[];state={'pods':list(pods)}
  class Handler(http.server.BaseHTTPRequestHandler):
   def log_message(self,*a):pass
   def do_DELETE(self):
    body=json.loads(self.rfile.read(int(self.headers['Content-Length'])));name=self.path.rsplit('/',1)[1];calls.append((self.path,body))
    state['pods']=[p for p in state['pods'] if p['metadata']['name']!=name]
    self.send_response(200);self.end_headers();self.wfile.write(json.dumps({'kind':'Pod','metadata':{'uid':body['preconditions']['uid'],'name':name}}).encode())
  def kub(*args,**kw):
   if '-l' in args:return json.dumps({'items':state['pods']})
   return json.dumps({'items':state['pods']+list(extra)})
  with tempfile.TemporaryDirectory() as tmp,patch.object(client,'console'):
   out=pathlib.Path(tmp);(out/(gate+'.json')).write_text(json.dumps({'pass':restore_pass}));sock=out/'api.sock'
   server=socketserver.UnixStreamServer(str(sock),Handler);th=threading.Thread(target=server.serve_forever,daemon=True);th.start()
   try:
    with patch.object(client,'OUT',out),patch.object(client,'kub',kub):
     r=client.release_idle_pods(gate,wait_s=2,sleep=lambda s:None);recs={f.stem:json.loads(f.read_text()) for f in out.glob('idle-pod-release*.json')};return r,calls,recs
   finally:server.shutdown();th.join(2);server.server_close()
 def leftovers(self):
  return [self.pod('decode-b-recompute','decode-b','11111111-1111-4111-8111-111111111111'),self.pod('decode-b-restore','decode-b','22222222-2222-4222-8222-222222222222'),
          self.pod('coordinator-healthy','coordinator','33333333-3333-4333-8333-333333333333'),self.pod('coordinator-restore','coordinator','44444444-4444-4444-8444-444444444444')]
 def test_deletes_every_leftover_with_uid_precondition_and_records_non_designated(self):
  pods=self.leftovers();out,calls,recs=self.run_release(pods)
  self.assertEqual(len(calls),4);self.assertEqual(len(out),4)
  for (path,body),p in zip(calls,sorted(pods,key=lambda p:p['metadata']['name'])):
   self.assertEqual(body['preconditions'],{'uid':p['metadata']['uid']});self.assertEqual(body['gracePeriodSeconds'],0);self.assertTrue(path.endswith('/pods/'+p['metadata']['name']))
  rec=recs['idle-pod-release-recompute'];self.assertEqual(rec['gate'],'recompute-acceptance');self.assertIs(rec['designated_fault'],False);self.assertEqual(rec['count'],4)
  self.assertIs(recs['idle-pod-release-reservation-recompute']['designated_fault'],False)
 def test_refuses_before_restore_gate(self):
  with self.assertRaises(RuntimeError):self.run_release(self.leftovers(),restore_pass=False)
 def test_refuses_foreign_pod_in_namespace(self):
  with self.assertRaises(RuntimeError):self.run_release(self.leftovers(),extra=[self.pod('stranger','decode-a','55555555-5555-4555-8555-555555555555',run='other-run')])
 def test_refuses_if_designated_target_present(self):
  for name,role in (('decode-a-restore','decode-a'),('decode-a-recompute','decode-a')):
   with self.assertRaises(RuntimeError):self.run_release(self.leftovers()+[self.pod(name,role,'66666666-6666-4666-8666-666666666666')])
 def test_refuses_unknown_role(self):
  with self.assertRaises(RuntimeError):self.run_release([self.pod('mystery','sidecar','77777777-7777-4777-8777-777777777777')])
 def test_overhead_pods_released_after_overhead_gate(self):
  pods=[self.pod('decode-a-overhead','decode-a','11111111-1111-4111-8111-111111111111'),self.pod('decode-b-overhead','decode-b','22222222-2222-4222-8222-222222222222'),self.pod('coordinator-overhead','coordinator','33333333-3333-4333-8333-333333333333')]
  out,calls,recs=self.run_release(pods,gate='overhead-acceptance');self.assertEqual(len(calls),3);self.assertIn('idle-pod-release-overhead',recs)
 def test_unknown_gate_refused(self):
  with self.assertRaises(RuntimeError):self.run_release(self.leftovers(),gate='healthy-acceptance')
 def test_stage_order_in_main(self):
  src=pathlib.Path(trials.__file__).read_text();m=src[src.index('def main'):]
  order=[m.index(x) for x in ("FTK8S_STAGE:calibrate","overhead_stage()","release_idle_pods('overhead-acceptance')","for stage in ('healthy','recompute','restore')","release_idle_pods('recompute-acceptance')")]
  self.assertEqual(order,sorted(order))

class Calibration(unittest.TestCase):
 """SYNTHETIC: same-platform reference (option 1)."""
 def setUp(self):self.saved=client.REF;client._reset_reference_for_tests(None)
 def tearDown(self):client._reset_reference_for_tests(self.saved)
 def obs(self,ids,finish=1,done=1,ok=True,rid='cmpl-00000000-0000-4000-8000-000000000001'):
  return {'token_ids':list(ids),'contract_satisfied':ok,'outcome':'complete' if ok else 'protocol_error','finish_count':finish,'done_count':done,'response_id':rid}
 def run_cal(self,d,c):
  seen={}
  def req(path,o):seen[path]=o;return d if path=='direct' else c
  with tempfile.TemporaryDirectory() as t,patch.object(client,'OUT',pathlib.Path(t)),patch.object(client,'console'):
   try:return trials.calibrate({'direct':'http://d','coordinator':'http://c'},req),json.loads((pathlib.Path(t)/'reference-calibration.json').read_text())
   except RuntimeError as e:
    p=pathlib.Path(t)/'reference-calibration.json';e.record=json.loads(p.read_text()) if p.exists() else None;raise
 def test_identical_outputs_become_reference_and_pinned_divergence_is_recorded(self):
  aws=[7281,11,1584,825,2097,911,4237,5942,13,22406,11,10339,3170,279,1849,374,14527,2385,22072,517]
  rec,disk=self.run_cal(self.obs(aws),self.obs(aws));self.assertEqual(client.REF,aws);self.assertTrue(rec['pass'])
  self.assertEqual(disk['pinned_first_divergence'],{'index':6,'expected':279,'actual':4237});self.assertEqual(disk['sha256'],client.reference_digest(aws))
 def test_direct_coordinator_mismatch_fails_closed_without_reference(self):
  a=list(client.PINNED_REF);b=a[:10]+[1]+a[11:]
  with self.assertRaises(RuntimeError) as cm:self.run_cal(self.obs(a),self.obs(b))
  self.assertIsNone(client.REF);self.assertFalse(cm.exception.record['pass']);self.assertEqual(cm.exception.record['direct_vs_coordinator_divergence']['index'],10)
 def test_contract_violations_refused(self):
  for d in (self.obs(client.PINNED_REF,finish=2),self.obs(client.PINNED_REF,done=0),self.obs(client.PINNED_REF,ok=False),self.obs(client.PINNED_REF[:19])):
   with self.assertRaises(RuntimeError):self.run_cal(d,self.obs(client.PINNED_REF))
   self.assertIsNone(client.REF)
 def test_reference_set_once_and_shape(self):
  client.set_reference(list(client.PINNED_REF))
  with self.assertRaises(RuntimeError):client.set_reference(list(client.PINNED_REF))
  client._reset_reference_for_tests(None)
  for bad in ([1]*19,[1.0]*20,[-1]+[1]*19,'x'):
   with self.assertRaises(RuntimeError):client.set_reference(bad)
 def test_requests_refused_before_calibration(self):
  with self.assertRaises(RuntimeError):client.run_request('healthy','http://127.0.0.1:9')
 def test_preflight_requires_uncalibrated_reference(self):
  self.assertIn('trials.client.REF is None',(P/'bootstrap.sh').read_text())

class GuestPreflight(unittest.TestCase):
 """Regression for run 20261125T0600Z: main() preflight raised TypeError (len(client.REF) with REF None)
 before OUT existed, so the guest recorded nothing. SYNTHETIC host facts; real code path."""
 def run_pf(self):
  saved=client.REF;client._reset_reference_for_tests(None)
  real_read=pathlib.Path.read_text;real_isfile=pathlib.Path.is_file
  def read_text(self_,*a,**k):return 'NAME="Amazon Linux"\nID="amzn"\n' if str(self_)=='/etc/os-release' else real_read(self_,*a,**k)
  def is_file(self_):return True if str(self_)=='/etc/rancher/k3s/k3s.yaml' else real_isfile(self_)
  with tempfile.TemporaryDirectory() as t:
   root=pathlib.Path(t);data=b'\x7fELF-fake-coordinator';(root/'coordinator-linux-amd64').write_bytes(data);up=b'\x7fELF-fake-upstream';(root/'coordinator-upstream-linux-amd64').write_bytes(up)
   try:
    with patch.object(trials.platform,'system',return_value='Linux'),patch.object(trials.platform,'machine',return_value='x86_64'),patch.object(trials.os,'geteuid',return_value=0),\
         patch.object(pathlib.Path,'read_text',read_text),patch.object(pathlib.Path,'is_file',is_file),patch.object(trials,'ROOT',root),patch.object(trials,'SHA',hashlib.sha256(data).hexdigest()),patch.object(trials,'UPSTREAM_SHA',hashlib.sha256(up).hexdigest()):
     return trials.guest_preflight()
   finally:client._reset_reference_for_tests(saved)
 def test_preflight_passes_with_uncalibrated_reference(self):
  self.run_pf()
 def test_preflight_rejects_already_calibrated_reference(self):
  real=client.set_reference
  with patch.object(client,'REF',list(client.PINNED_REF)):
   pass
  saved=client.REF
  try:
   client._reset_reference_for_tests(list(client.PINNED_REF))
   with patch.object(client,'_reset_reference_for_tests',lambda ids=None:None):
    with self.assertRaises(RuntimeError):self.run_pf()
  finally:client._reset_reference_for_tests(saved)
 def test_early_failure_is_written_to_console(self):
  buf=io.StringIO()
  class CM:
   def __enter__(s):return buf
   def __exit__(s,*a):return False
  with patch('builtins.open',lambda *a,**k:CM()):trials.early_failure(TypeError('boom'))
  self.assertIn('FTK8S_DATA:{"terminal":{"pass":false,"arm":"preflight","error":"TypeError"',buf.getvalue())
if __name__=='__main__':unittest.main()


class LongPromptSpecs(unittest.TestCase):
    """Long-prompt runs (2026-11-26) must leave the default 10-token configuration unchanged."""
    def test_default_bounds_unchanged(self):
        self.assertEqual(len(client.PROMPT), 10); self.assertEqual(client.STREAM_TIMEOUT_S, 40); self.assertEqual(client.PREFILL_ALLOWANCE_NS, 0)
        self.assertIsNone(client.ATTEMPT_STALL_S)  # default coordinator stall bound (10 s) for the 10-token prompt

    def test_specs_have_reference_shape_and_nest(self):
        specs = {int(p.stem[4:]): json.loads(p.read_text()) for p in sorted((pathlib.Path(__file__).parent / 'prompts').glob('long*.json'))}
        self.assertIn(512, specs); self.assertIn(4096, specs)
        for n, s in specs.items():
            self.assertEqual(set(s), {'prompt_ids', 'expected_output', 'model'}); self.assertEqual(len(s['prompt_ids']), n)
            self.assertEqual(len(s['expected_output']), 20); self.assertEqual(s['model'], client.SPEC['model'])
        for a in specs:
            for b in specs:
                if a < b: self.assertEqual(specs[b]['prompt_ids'][:a], specs[a]['prompt_ids'])  # same source text, nested prefixes

    def test_worker_reads_designated_prompt_from_env_only_when_set(self):
        src = (pathlib.Path(__file__).parent / 'image/service.py').read_text()
        self.assertIn("os.environ.get('DESIGNATED_PROMPT_IDS')", src); self.assertIn("original=self.designated", src)
        self.assertIn("'State one fact about fault-tolerant systems.'", src)  # default text still the fallback
        self.assertIn("os.environ.get('WARMUP_FORWARD','0')=='1'", src)  # warm standby is opt-in; default unchanged

    def test_compact_replaces_long_prompt_copies_only(self):
        import client as c
        saved = c.PROMPT
        try:
            c.PROMPT = list(range(100, 140)); c.PROMPT_SHA256 = 'x'
            r = c.compact({'a': c.PROMPT + [7, 8], 'b': [1, 2], 'c': [{'p': list(c.PROMPT)}]})
            self.assertEqual(r['a'], {'prompt_ref': 'x', 'prompt_n': 40, 'tail': [7, 8]}); self.assertEqual(r['b'], [1, 2]); self.assertEqual(r['c'][0]['p']['tail'], [])
            c.PROMPT = [1, 2, 3]; self.assertEqual(c.compact({'a': [1, 2, 3]}), {'a': [1, 2, 3]})
        finally:
            c.PROMPT = saved

    def test_worker_accepts_stock_llmd_kv_transfer_params(self):
        # Regression 20261128T1254Z-aws-k8s-u0: the stock llm-d coordinator adds kv_transfer_params (decode-only marker);
        # the worker answered HTTP 400 ('unsupported keys'), so U0 never reached the fault. vLLM ignores it without a connector.
        src = (pathlib.Path(__file__).parent / 'image/service.py').read_text()
        self.assertIn("'repetition_penalty','kv_transfer_params'}", src)
