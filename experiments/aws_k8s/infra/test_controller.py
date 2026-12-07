import base64, hashlib, io, json, os, pathlib, tarfile, tempfile, unittest
from unittest.mock import patch
import controller as c
import support
P=pathlib.Path
FAKE_AKIA,FAKE_ASIA='AKIA'+'ABCDEFGHIJKLMNOP','ASIA'+'ABCDEFGHIJKLMNOP'  # assembled at runtime so secret scanners do not flag the fixture
class Tests(unittest.TestCase):
 def setUp(self):
  self.run,self.infra=support.make_run(); self.bounds=c.load_bounds(self.run); self.p=self.run; self.b=self.p/'src'; self.b.mkdir(); self.o=self.infra; self.elf=b'\x7fELF\x02\x01'+bytes(12)+b'\x3e\0'+bytes(64); self.sha=hashlib.sha256(self.elf).hexdigest()
  for n,v in [('coord',self.elf),('run.sh',b'#!/bin/bash\ntrue\n'),('trials.py',b'print(1)\n')]: (self.b/n).write_bytes(v)
  (self.b/'coord').chmod(0o755)
 def test_pack(self):
  r=c.pack(self.b,self.sha,self.o); self.assertEqual(r['coordinator'],'coord'); data=(self.o/'package.tgz').read_bytes(); self.assertEqual(r['sha256'],hashlib.sha256(data).hexdigest()); self.assertEqual(tarfile.open(fileobj=io.BytesIO(data)).extractfile('bundle/coord').read(),self.elf)
 def test_pack_reject(self):
  (self.b/'bad').symlink_to('/dev/null'); self.assertRaises(ValueError,c.pack,self.b,self.sha,self.o); (self.b/'bad').unlink(); self.assertRaises(ValueError,c.pack,self.b,'1'*64,self.o)
 def test_clock(self):
  b=self.bounds; self.assertLess(c.minutes(b.start,b)*60,b.clean-b.start); self.assertRaises(ValueError,c.minutes,b.clean-179,b); self.assertRaises(ValueError,c.minutes,b.start-1,b)
 def test_template(self):
  t=c.template('a'*64,10,self.bounds); self.assertTrue(t['Parameters']['Delivery']['NoEcho']); self.assertEqual(set(t['Parameters']),{'Delivery'}); resources=t['Resources']; self.assertEqual(set(resources),{'Worker','EgressOnly'}); worker=resources['Worker']; self.assertEqual(worker['Properties']['InstanceType'],'m7i-flex.large'); self.assertNotIn('SecurityGroupIngress',resources['EgressOnly']['Properties']); self.assertNotIn('IamInstanceProfile',worker['Properties']); self.assertNotIn('KeyName',worker['Properties']); self.assertIn('CreationPolicy',worker); self.assertIn('sha256sum',json.dumps(worker)); self.assertIn(str(self.bounds.clean-180),json.dumps(worker))
 def test_template_instance_type_follows_bounds(self):
  run,_=support.make_run(instance_type='c7i-flex.large'); t=c.template('a'*64,10,c.load_bounds(run)); self.assertEqual(t['Resources']['Worker']['Properties']['InstanceType'],'c7i-flex.large')
 def test_safe_console(self):
  raw='AWS_SECRET=secret\nFTK8S_ERROR:model:2:46\nFTK8S_STAGE:MySecretKey\nFTINFRA_DONE\n'; got=c.console(base64.b64encode(raw.encode()).decode()); self.assertEqual(got,['FTK8S_ERROR:model:2:46','FTINFRA_DONE']); self.assertEqual(c.console(raw),got)
 def test_ledger(self):
  st=c.Store(self.o); st.reserve('create'); self.assertRaises(ValueError,c.Store(self.o).reserve,'create'); self.assertIn('create',c.Store(self.o).d['spent'])
 # --- bounds / run dir
 def test_bounds_valid_defaults(self):
  run,_=support.make_run(instance_type=None); b=c.load_bounds(run); self.assertEqual(b.instance_type,'m7i-flex.large'); self.assertEqual(b.hard-b.start,3600); self.assertEqual(b.hard-b.clean,900); self.assertEqual(b.sha256,c.digest((run/'run-bounds.json').read_bytes()))
 def test_bounds_rejections(self):
  bad=[dict(run_id='aws-k8s-20261124t1430z'),dict(run_id='ft-llm-k8s-20261124T1430Z'),dict(region='us-east-1'),dict(instance_type='p5.48xlarge'),dict(instance_type='t4g.large'),dict(max_ec2=2),dict(max_ec2=True),dict(max_usd=6),dict(max_usd=0),dict(max_faults=25),dict(max_faults=-1),
   dict(hard_stop_utc='2026-11-24T15:30:01+00:00'),dict(cleanup_by_utc='2026-11-24T15:20:00+00:00'),dict(cleanup_by_utc='2026-11-24T14:30:00+00:00'),dict(start_utc='2026-11-24T14:30:00+02:00'),dict(start_utc='garbage'),dict(max_ec2=None)]
  for o in bad:
   run,_=support.make_run(**o)
   with self.subTest(o),self.assertRaises(c.Guard): c.load_bounds(run)
  run,_=support.make_run(); (run/'run-bounds.json').write_text('[1]')
  with self.assertRaises(c.Guard): c.load_bounds(run)
 def test_bounds_z_suffix_ok(self):
  run,_=support.make_run(start_utc='2026-11-24T14:30:00Z',cleanup_by_utc='2026-11-24T15:15:00Z',hard_stop_utc='2026-11-24T15:30:00Z'); self.assertEqual(c.load_bounds(run).start,c.stamp('2026-11-24T14:30:00+00:00'))
 def test_allowed_types_constant(self): self.assertEqual(set(c.ALLOWED_TYPES),{'m7i-flex.large','c7i-flex.large'})
 def test_run_dir_resolution(self):
  root=self.run.parent; self.assertEqual(c.resolve_run_dir(self.run,root),self.run)
  with self.assertRaisesRegex(c.Guard,'run-dir-outside-results'): c.resolve_run_dir(self.run,root/'elsewhere')
  link=root/'link'; link.symlink_to(self.run)
  with self.assertRaisesRegex(c.Guard,'bad-run-dir'): c.resolve_run_dir(link,root)
  with self.assertRaisesRegex(c.Guard,'bad-run-dir'): c.resolve_run_dir(root/'nope',root)
  with self.assertRaisesRegex(c.Guard,'run-dir-outside-results'): c.resolve_run_dir(root,root)
  other=P(tempfile.mkdtemp()).resolve(); self.addCleanup(other.rmdir)
  with self.assertRaisesRegex(c.Guard,'run-dir-outside-results'): c.resolve_run_dir(other,root)
 def test_default_results_root_and_no_code_dir_state(self):
  self.assertEqual(c.RESULTS_ROOT,c.HERE.parents[2]/'results'); self.assertFalse((c.HERE/'state.json').exists()); self.assertFalse(list(c.HERE.glob('.input-*')))
 def test_main_status_and_pack_use_run_dir(self):
  with patch('sys.stdout',new_callable=io.StringIO) as out: self.assertEqual(c.main(['--run-dir',str(self.run),'status'],root=self.run.parent),0)
  self.assertEqual(json.loads(out.getvalue()),{'spent':[],'ack':[],'ids':{},'markers':[]})
  with patch('sys.stdout',new_callable=io.StringIO): self.assertEqual(c.main(['--run-dir',str(self.run),'pack',str(self.b),'--coordinator-sha256',self.sha],root=self.run.parent),0)
  self.assertTrue((self.infra/'package.tgz').is_file()); self.assertTrue((self.infra/'operation.lock').is_file()); self.assertFalse((c.HERE/'package.tgz').exists())
 def test_main_run_requires_authorization(self):
  with self.assertRaises(SystemExit),patch('sys.stderr',new_callable=io.StringIO): c.main(['--run-dir',str(self.run),'run'],root=self.run.parent)
 # --- redaction / CloudError
 def test_redaction(self):
  secret='A'*20+'b'*20; s=f'x https://bucket.s3.eu-north-1.amazonaws.com/k?X-Amz-Signature=abc123&X-Amz-Credential=zz y {FAKE_AKIA} {FAKE_ASIA} key={secret} ok'
  r=c.redact(s,True)
  for bad in ('amazonaws','X-Amz','AKIA','ASIA',secret,'abc123'): self.assertNotIn(bad,r)
  self.assertIn('ok',r); self.assertIn(secret,c.redact(s)); self.assertNotIn('AKIA',c.redact(s)); self.assertNotIn('X-Amz-Signature=abc',c.redact('a X-Amz-Signature=abc123 b'))
 def test_cloud_error_detail_bounded_redacted(self):
  msg='aws: [ERROR]: Could not connect to "https://s3.eu-north-1.amazonaws.com/?X-Amz-Signature=deadbeef" '+FAKE_AKIA+' '+'z'*1000; e=c.CloudError('s3','op','CliError',False,msg)
  self.assertLessEqual(len(e.detail),300); self.assertIn('Could not connect',e.detail)
  for bad in ('amazonaws','deadbeef','AKIA'): self.assertNotIn(bad,e.detail)
  self.assertEqual(str(e),'s3:op:CliError'); self.assertEqual(c.CloudError('a','b','c').detail,'')
 def test_safe_value_new_keys(self):
  v={'delete_sent_unix_ns':1_700_000_000_000_000_000,'ttft_s':0.25,'e2e_s':1.5,'tokens_per_s':12.5,'mode':'restore','i':3,'checkpoint_bytes':4096,'sha256':'a'*64,'bytes':10,'n':2,'secret_ns':'x','free':'text','token_unix_ns':[1<<62,5],'import_unix_ns':1<<63,'restore_s':float('inf'),'recompute_s':7,'gone_unix_ns':-(1<<62)}
  r=c.safe_value(v); self.assertEqual(r['delete_sent_unix_ns'],1_700_000_000_000_000_000); self.assertEqual(r['ttft_s'],0.25); self.assertEqual(r['token_unix_ns'],[1<<62,5]); self.assertEqual(r['mode'],'restore'); self.assertEqual(r['sha256'],'a'*64); self.assertEqual(r['recompute_s'],7)
  for k in ('free','secret_ns','import_unix_ns','restore_s'): self.assertNotIn(k,r)
  self.assertEqual(r['gone_unix_ns'],-(1<<62))
  self.assertIs(c.safe_value(1<<40),c.DROP); self.assertIs(c.safe_value(0.5),c.DROP); self.assertIs(c.safe_value(0.5,key='x_ns'),c.DROP)
 def test_new_event_names(self):
  names=[f'{m}-{k}' for m in ('healthy','recompute','restore') for k in ('fault-receipt','recovery-observation','token-times')]+['healthy-path-observation','metrics-inputs','evidence-digest']
  for n in names: self.assertEqual(list(c.evidence('FTK8S_DATA:'+json.dumps({n:{'token_unix_ns':[1<<60],'ttft_s':0.5,'junk':'x'}}))),[(n,{'token_unix_ns':[1<<60],'ttft_s':0.5})],n)
  for n in ('healthy-token-timesx','other-metrics-inputs','restore-secret'): self.assertEqual(list(c.evidence('FTK8S_DATA:'+json.dumps({n:{'n':1}}))),[],n)
 def test_merge_text(self):
  a='line1\nline2\nline3\n'*10; self.assertEqual(c.merge_text('',a),a); self.assertEqual(c.merge_text(a,a),a); self.assertEqual(c.merge_text(a,a[10:]),a)
  big=''.join(f'row {i:05d} abcdefghijklmnopqrstuvwxyz0123456789\n' for i in range(300)); w1=big[:6000]; w2=big[4000:9000]; w3=big[8500:]
  m=c.merge_text(c.merge_text(w1,w2),w3); self.assertEqual(m,big); self.assertTrue(c.merge_text(w1,w1+'more').startswith(w1))
  self.assertIn('discontinuity',c.merge_text('aaaa\n','zzzz\n'))
if __name__=='__main__': unittest.main()
