import base64, hashlib, json, pathlib, unittest
from unittest.mock import patch
import controller as c
import support
class Sim:
 def __init__(self,bounds,fail=None): self.b=bounds; self.owner=None; self.fail=fail; self.calls=[]; self.shapes=[]; self.bucket=False; self.obj=None; self.stack=None; self.instance='i-'+'1'*17; self.sg='sg-'+'2'*17; self.eni='eni-'+'3'*17; self.vol='vol-'+'4'*17; self.uuid='12345678-1234-1234-1234-123456789012'; self.arn=f'arn:aws:cloudformation:{c.REGION}:{c.ACCOUNT}:stack/{bounds.run_id}/{self.uuid}'; self.leftover_volume=None
 def call(self,svc,op,args=(),payload=None,text=False):
  self.calls.append(op); self.shapes.append((svc,op,tuple(args),payload)); p=payload or {}; absent=lambda:c.CloudError(svc,op,'404',True)
  if self.fail==op: raise c.CloudError(svc,op,'AccessDenied')
  if op=='get-caller-identity':return {'Account':c.ACCOUNT}
  if op=='head-bucket':
   if self.bucket and getattr(self,'lag',0)>0:self.lag-=1;raise absent()  # S3 read-after-create lag
   if not self.bucket:raise absent()
   return {'BucketRegion':c.REGION}
  if op=='create-bucket':self.bucket=True; self.tags=p['CreateBucketConfiguration']['Tags'];return {}
  if op=='get-bucket-tagging':return {'TagSet':self.tags}
  if op=='get-public-access-block':return {'PublicAccessBlockConfiguration':dict.fromkeys(c.BLOCK,True)}
  if op=='get-bucket-encryption':return {'ServerSideEncryptionConfiguration':{'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'AES256'}}]}}
  if op=='get-bucket-versioning':return {}
  if op=='get-bucket-ownership-controls':return {'OwnershipControls':{'Rules':[{'ObjectOwnership':'BucketOwnerEnforced'}]}}
  if op=='put-object': self.obj=self.check;return {}
  if op=='head-object':
   if self.obj and getattr(self,'objlag',0)>0:self.objlag-=1;raise absent()  # S3 read-after-write lag on a new bucket
   if not self.obj:raise absent()
   return {'ContentLength':self.size,'ChecksumSHA256':self.obj,'ServerSideEncryption':'AES256'}
  if op=='presign':return f'https://s3.{c.REGION}.amazonaws.com/{args[0][5:]}?X-Amz-Signature='+('f'*64)
  if op=='create-stack': self.assert_create=p; self.stack='CREATE_IN_PROGRESS'; return {'StackId':self.arn}
  if op=='describe-stacks':
   if not self.stack:raise absent()
   return {'Stacks':[{'StackId':self.arn,'StackName':self.b.run_id,'StackStatus':self.stack,'Tags':[{'Key':'FtOwner','Value':self.owner}]}]}
  if op=='describe-stack-events':return {'StackEvents':[{'LogicalResourceId':name,'ResourceType':kind,'PhysicalResourceId':i} for name,kind,i in [('Worker','AWS::EC2::Instance',self.instance),('EgressOnly','AWS::EC2::SecurityGroup',self.sg)]]}
  if op=='describe-instances':return {'Reservations':([{'Instances':[{'InstanceId':self.instance,'InstanceType':self.b.instance_type,'State':{'Name':'running'},'Tags':[{'Key':'FtRun','Value':self.b.run_id}],'BlockDeviceMappings':[{'Ebs':{'VolumeId':self.vol}}],'NetworkInterfaces':[{'NetworkInterfaceId':self.eni}]}]}] if self.stack=='CREATE_IN_PROGRESS' else [])}
  if op=='get-console-output':return {'Output':base64.b64encode(b'private stuff\nFTINFRA_DONE\n').decode()}
  if op=='delete-stack':assert p['StackName']==self.arn;self.stack='DELETE_COMPLETE';return {}
  if op=='describe-volumes':return {'Volumes':[{'VolumeId':self.vol}] if self.leftover_volume=='always' or (self.leftover_volume=='after-delete' and self.stack=='DELETE_COMPLETE') else []}
  if op=='describe-network-interfaces':return {'NetworkInterfaces':[]}
  if op=='describe-security-groups':return {'SecurityGroups':[]}
  if op=='list-objects-v2':return {'Contents':[{'Key':c.KEY}] if self.obj else []}
  if op=='delete-object':self.obj=None;return {}
  if op=='delete-bucket':self.bucket=False;return {}
  raise AssertionError(op)
class Lifecycle(unittest.TestCase):
 def make(self,fail=None,**over):
  run,d=support.make_run(**over); data=b'x'; (d/'package.tgz').write_bytes(data); r={'sha256':c.digest(data),'bytes':len(data)}; c.store_json(d,'package.json',r); st=c.Store(d); bounds=c.load_bounds(run); sim=Sim(bounds,fail); sim.check=base64.b64encode(hashlib.sha256(data).digest()).decode(); sim.size=len(data); self.clock=bounds.start+200; ctl=c.Control(st,sim,bounds,now=lambda:self.clock,sleep=self.sleep); self.run_dir=run; return sim,st,ctl
 def sleep(self,n):self.clock+=n
 def test_complete(self):
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner'];self.assertTrue(ctl.run());self.assertTrue(st.d['clean']);self.assertFalse(sim.bucket); self.assertIsNone(sim.obj);self.assertEqual(sim.calls.count('create-stack'),1);self.assertEqual(sim.calls.count('delete-stack'),1);self.assertEqual(sim.assert_create['OnFailure'],'DELETE');self.assertLessEqual(sim.assert_create['TimeoutInMinutes']*60,ctl.b.clean-ctl.b.start);self.assertRaises(ValueError,ctl.initialize);self.assertNotIn('Signature',json.dumps(st.d));before=list(st.d['spent']);self.assertTrue(ctl.cleanup());self.assertEqual(before,st.d['spent'])
  self.assertEqual(sim.assert_create['StackName'],ctl.b.run_id)
 def test_accepted_but_initially_invisible(self):
  sim,st,ctl=self.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();ctl.create();sim.stack=None;self.assertFalse(ctl.dropstack());sim.stack='CREATE_IN_PROGRESS';self.assertTrue(ctl.cleanup());self.assertEqual(sim.calls.count('delete-stack'),1)
 def test_ambiguous_create_restart(self):
  sim,st,ctl=self.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();st.reserve('create');sim.stack='CREATE_IN_PROGRESS';recovered=c.Control(c.Store(st.dir),sim,ctl.b,now=lambda:self.clock,sleep=self.sleep);self.assertTrue(recovered.cleanup());self.assertEqual(sim.calls.count('create-stack'),0);self.assertEqual(sim.calls.count('delete-stack'),1)
 def test_evidence_no_free_strings(self):
  sim,st,ctl=self.make();ctl.capture('FTK8S_DATA:'+json.dumps({'healthy-stream':{'match':False,'ids':[1,2,3],'response_id':'X-Amz-Signature=secret','extra':'confidential','first_divergence':{'index':0,'expected':7281,'actual':4710},'done':1}}));self.assertEqual(st.d['guest_data']['healthy-stream']['ids'],[1,2,3]); self.assertNotIn('Signature',json.dumps(st.d));self.assertNotIn('confidential',json.dumps(st.d))
 def test_new_bucket_visible_after_propagation_lag(self):
  # Regression 20261126T0800Z: create-bucket succeeded, the immediate head-bucket returned 404, run aborted.
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; sim.lag=3; self.assertTrue(ctl.run()); self.assertTrue(st.d['clean'])
  self.assertEqual(sim.calls.count('create-bucket'),1)
 def test_new_object_visible_after_propagation_lag(self):
  # Regression 20261128T1224Z-aws-k8s-long512: put-object succeeded, the immediate head-object returned 404, run aborted.
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; sim.objlag=3; self.assertTrue(ctl.run()); self.assertTrue(st.d['clean'])
  self.assertEqual(sim.calls.count('put-object'),1)
 def test_new_object_never_visible_fails_closed_bounded(self):
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; sim.objlag=10**6; self.assertFalse(ctl.run())
  self.assertEqual(st.d['run_error'],'missing-upload'); self.assertEqual(sim.calls.count('put-object'),1); self.assertNotIn('create-stack',sim.calls)
  self.assertLessEqual(sim.calls.count('head-object'),c.BUCKET_VISIBLE_TRIES+4)
 def test_new_bucket_never_visible_fails_closed_bounded(self):
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; sim.lag=10**6; self.assertFalse(ctl.run())
  self.assertEqual(st.d['run_error'],'missing-new-bucket'); self.assertEqual(sim.calls.count('create-bucket'),1); self.assertNotIn('create-stack',sim.calls)
  self.assertLessEqual(sim.calls.count('head-bucket'),c.BUCKET_VISIBLE_TRIES+4)
 def test_upload_failure(self):
  sim,st,ctl=self.make('put-object');ctl.initialize();sim.owner=st.d['owner']; self.assertFalse(ctl.run());self.assertFalse(sim.bucket);self.assertNotIn('create-stack',sim.calls);self.assertNotIn('delete-stack',sim.calls)
  self.assertEqual(st.d['run_error'],'s3api:put-object:AccessDenied')
 def test_cloud_error_detail_persisted_in_state(self):
  sim,st,ctl=self.make();ctl.initialize();e=c.CloudError('cloudformation','describe-stacks','ParamValidation',False,'aws: [ERROR]: An error occurred (ParamValidation): Error parsing parameter at https://x.example/?X-Amz-Signature=abc '+'AKIA'+'ABCDEFGHIJKLMNOP')
  ctl.error('run_error',e); self.assertEqual(st.d['run_error'],'cloudformation:describe-stacks:ParamValidation'); d=st.d['run_error_detail']; self.assertIn('Error parsing parameter',d); self.assertLessEqual(len(d),300)
  for bad in ('x.example','AKIA','Signature=abc'): self.assertNotIn(bad,d)
  self.assertEqual(c.Store(st.dir).d['run_error_detail'],d)
 # --- raw evidence
 def test_raw_console_and_guest_data_preserved(self):
  sim,st,ctl=self.make(); rec={'healthy-stream':{'match':True,'free':'not-allowlisted https://h.example/p?X-Amz-Signature=zz'}}
  a='boot 1\nFTK8S_DATA:'+json.dumps(rec)+'\nFTINFRA_START\n'+'AKIA'+'ABCDEFGHIJKLMNOP leaked\n'; b=a[20:]+'FTINFRA_DONE\n'
  ctl.capture(a);ctl.capture(a);ctl.capture(b);raw=self.run_dir/'raw'
  log=(raw/'console.log').read_text(); self.assertEqual(log.count('FTINFRA_START'),1); self.assertIn('FTINFRA_DONE',log); self.assertIn('boot 1',log); self.assertNotIn('AKIA',log); self.assertNotIn('Signature',log)
  lines=(raw/'guest-data.jsonl').read_text().splitlines(); self.assertEqual(len(lines),1); r=json.loads(lines[0]); self.assertIn('not-allowlisted',r['healthy-stream']['free']); self.assertNotIn('h.example',lines[0]); self.assertNotIn('Signature',lines[0])
  self.assertNotIn('free',st.d['guest_data']['healthy-stream']); self.assertEqual((raw/'console.log').stat().st_mode&0o777,0o600)
  fresh=c.Control(c.Store(st.dir),sim,ctl.b,now=lambda:self.clock,sleep=self.sleep);fresh.capture(b);self.assertEqual((raw/'console.log').read_text(),log); self.assertEqual((raw/'guest-data.jsonl').read_text().splitlines(),lines)
 def test_raw_unparsable_and_nonallowlisted_names(self):
  sim,st,ctl=self.make(); ctl.capture('FTK8S_DATA:{broken https://u.example/x\nFTK8S_DATA:{"mystery":{"a":1}}\nFTINFRA_DONE'); L=[json.loads(x) for x in (self.run_dir/'raw'/'guest-data.jsonl').read_text().splitlines()]
  self.assertEqual(L[1],{'mystery':{'a':1}}); self.assertIn('unparsed',L[0]); self.assertNotIn('u.example',json.dumps(L[0])); self.assertNotIn('mystery',st.d.get('guest_data',{}))
 def test_final_console_reads_latest_true_and_false(self):
  sim,st,ctl=self.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();ctl.create();ctl.discover();seen=[];orig=sim.call
  def call(s,o,*args):
   if o=='get-console-output':seen.append(args[1]['Latest'])
   return orig(s,o,*args)
  sim.call=call;ctl.final_console();self.assertEqual(seen,[True,False]);self.assertIn('FTINFRA_DONE',(self.run_dir/'raw'/'console.log').read_text())
 # --- inventory
 def test_inventory_files_written_by_run(self):
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; self.assertTrue(ctl.run()); ev=self.run_dir/'evidence'
  pre=json.loads((ev/'cloud-inventory-preflight.json').read_text()); fin=json.loads((ev/'cloud-inventory-final.json').read_text())
  self.assertTrue(pre['zero_run_owned']); self.assertTrue(fin['zero_run_owned']); self.assertEqual(fin['stack']['status'],'DELETE_COMPLETE'); self.assertEqual(pre['stack']['status'],'absent'); self.assertEqual(fin['caller_account'],c.ACCOUNT); self.assertEqual(fin['bucket'],{'name':'ftk8s-'+st.d['owner'],'exists':False}); self.assertRegex(fin['timestamp_utc'],r'^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$'); self.assertEqual(fin['run_id'],ctl.b.run_id)
  self.assertLess(sim.calls.index('describe-instances'),sim.calls.index('create-bucket')); self.assertLess(sim.calls.index('head-bucket'),sim.calls.index('create-bucket'))
  self.assertNotIn('Credential',json.dumps(fin)); self.assertTrue(st.d['final_inventory_zero'])
 def test_final_inventory_nonzero_fails_closed(self):
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; sim.leftover_volume='after-delete'
  # a leftover tagged volume must keep inventory(True) from verifying and the run from being clean
  self.assertFalse(ctl.run()); self.assertFalse(st.d['clean']); self.assertFalse(st.d['exact_attached_ids_verified'])
  fin=json.loads((self.run_dir/'evidence'/'cloud-inventory-final.json').read_text()); self.assertFalse(fin['zero_run_owned']); self.assertEqual(fin['run_owned']['volumes'],[sim.vol]); self.assertFalse(st.d['final_inventory_zero'])
 def test_preflight_refuses_existing_run_owned_resources(self):
  sim,st,ctl=self.make(); ctl.initialize(); sim.owner=st.d['owner']; sim.leftover_volume='always'; self.assertFalse(ctl.run()); self.assertEqual(st.d['run_error'],'preflight-run-owned-resources-exist'); self.assertNotIn('create-bucket',sim.calls)
 def test_inventory_command_is_read_only(self):
  sim,st,ctl=self.make(); ctl.mode='inventory'; out=ctl.cloud_inventory('manual'); self.assertTrue(out['zero_run_owned']); self.assertIsNone(out['bucket']); self.assertTrue((self.run_dir/'evidence'/'cloud-inventory-manual.json').is_file())
  self.assertTrue(set(sim.calls)<={'get-caller-identity','describe-instances','describe-volumes','describe-security-groups','describe-network-interfaces','describe-stacks','head-bucket'})
 # --- clock semantics
 def test_clock_after_cleanup_by_only_teardown_and_readback(self):
  sim,st,ctl=self.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();ctl.create();ctl.discover();n=len(sim.calls);self.clock=ctl.b.clean+1
  for f in (ctl.identity,ctl.stage,ctl.create,lambda:ctl.stack(),ctl.discover,lambda:ctl.call('ec2','describe-instances',p={})):
   with self.assertRaisesRegex(c.Guard,'after-cleanup-by|outside-create-window'):f()
  self.assertFalse(ctl.observe());self.assertEqual(len(sim.calls),n)
  self.assertTrue(ctl.cleanup());self.assertIn('delete-stack',sim.calls);self.assertIn('delete-bucket',sim.calls);self.assertTrue(st.d['final_inventory_zero'])
  self.assertTrue(ctl.cloud_inventory('manual')['zero_run_owned'])
 def test_clock_after_hard_stop_cleanup_and_inventory_still_work(self):
  sim,st,ctl=self.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();ctl.create();self.clock=ctl.b.hard+5;n=len(sim.calls)
  with self.assertRaisesRegex(c.Guard,'hard-stop'):ctl.identity()
  self.assertFalse(ctl.observe());self.assertEqual(len(sim.calls),n)
  self.assertFalse(ctl.cleanup()); self.assertIn('delete-stack',sim.calls); self.assertEqual(sim.calls.count('delete-stack'),1)
  self.assertTrue(ctl.cleanup()); self.assertTrue(ctl.cloud_inventory('manual')['zero_run_owned'])
 def test_forward_call_refused_before_start(self):
  sim,st,ctl=self.make();self.clock=ctl.b.start-1
  with self.assertRaisesRegex(c.Guard,'before-start'):ctl.identity()
  with self.assertRaises(c.Guard):ctl.initialize()
  self.assertEqual(sim.calls,[])
if __name__=='__main__':unittest.main()
