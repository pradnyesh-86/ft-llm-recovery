"""Aws.call payload handling + ParamValidation regression (offline; real CLI only against 127.0.0.1:9)."""
import json, os, pathlib, stat, subprocess, sys, tempfile, unittest
from unittest.mock import patch
import controller as c
import support, test_lifecycle as lifecycle
P=pathlib.Path
def prod_aws(infra,cfg):
 with patch.object(c,'AWS',P(sys.executable)): return c.Aws(infra,config_path=cfg)
class PayloadFile(unittest.TestCase):
 def setUp(self):
  self.run,self.infra=support.make_run(); self.cfg=self.infra/'cfg'; self.cfg.write_text('[default]\nregion=eu-north-1\n'); self.aws=prod_aws(self.infra,self.cfg)
 def leftovers(self): return list(self.infra.glob('.input-*'))
 def fake_run(self,seen,rc=0,exc=None):
  def run(cmd,**kw):
   i=cmd.index('--cli-input-json'); arg=cmd[i+1]; path=P(arg[len('file://'):]); st=path.stat()
   seen.update(cmd=cmd,arg=arg,path=path,mode=stat.S_IMODE(st.st_mode),reg=stat.S_ISREG(st.st_mode),text=path.read_text(),kw=kw)
   if exc: raise exc
   return subprocess.CompletedProcess(cmd,rc,b'{"ok":1}',b'aws: [ERROR]: An error occurred (ParamValidation): nope https://u.example/?X-Amz-Signature=q')
  return run
 def test_payload_goes_through_0600_file_in_infra_dir(self):
  payload={'StackName':'s','Parameters':[{'ParameterKey':'k','ParameterValue':'é"\n'}]}; seen={}
  with patch.object(c.subprocess,'run',self.fake_run(seen)): self.assertEqual(self.aws.call('cloudformation','describe-stacks',payload=payload),{'ok':1})
  self.assertEqual(seen['text'],json.dumps(payload)); self.assertEqual(seen['mode'],0o600); self.assertTrue(seen['reg']); self.assertEqual(seen['path'].parent,self.infra); self.assertEqual(seen['arg'],'file://'+str(seen['path']))
  self.assertEqual(seen['kw']['stdin'],subprocess.DEVNULL)
  for x in seen['cmd']: self.assertNotIn('/dev/stdin',x); self.assertNotEqual(x,'-')
  self.assertFalse(seen['path'].exists()); self.assertEqual(self.leftovers(),[])
 def test_file_removed_on_cli_error_timeout_and_oserror(self):
  for kw,code in [(dict(rc=255),'ParamValidation'),(dict(exc=subprocess.TimeoutExpired('x',1)),'TransportUnknown'),(dict(exc=OSError('boom')),'TransportUnknown')]:
   seen={}
   with self.subTest(code),patch.object(c.subprocess,'run',self.fake_run(seen,**kw)),self.assertRaises(c.CloudError) as cm: self.aws.call('ec2','describe-instances',payload={'Filters':[]})
   self.assertEqual(cm.exception.code,code); self.assertFalse(seen['path'].exists()); self.assertEqual(self.leftovers(),[])
  self.assertNotIn('x.example',cm.exception.detail)
 def test_error_detail_kept_redacted(self):
  seen={}
  with patch.object(c.subprocess,'run',self.fake_run(seen,rc=255)),self.assertRaises(c.CloudError) as cm: self.aws.call('ec2','describe-instances',payload={})
  self.assertIn('ParamValidation',cm.exception.detail); self.assertNotIn('u.example',cm.exception.detail); self.assertNotIn('X-Amz',cm.exception.detail)
 def test_no_payload_no_input_file(self):
  with patch.object(c.subprocess,'run',lambda cmd,**kw:subprocess.CompletedProcess(cmd,0,b'{"x":1}',b'')) as _:
   self.assertEqual(self.aws.call('sts','get-caller-identity'),{'x':1}); self.assertEqual(self.leftovers(),[])
 def test_production_defaults_unchanged(self):
  cmd=self.aws.command('sts','get-caller-identity'); self.assertEqual(cmd[1:5],['--profile',c.PROFILE,'--region',c.REGION]); self.assertNotIn('--endpoint-url',cmd); self.assertNotIn('--cli-input-json',cmd)
  env=self.aws.environ(); self.assertEqual(env['AWS_MAX_ATTEMPTS'],'1'); self.assertNotIn('AWS_PROFILE',env); self.assertNotIn('AWS_ENDPOINT_URL',env); self.assertEqual(c.REGION,'eu-north-1')
  self.assertEqual(self.aws.command('s3','presign',['s3://b/k'])[-5:-3],['--endpoint-url','https://s3.eu-north-1.amazonaws.com'])
AWSBIN=c.AWS
@unittest.skipUnless(AWSBIN.is_file(),'AWS CLI not found (set AWS_CLI); offline CLI sandbox regression test cannot run')
class SandboxCli(unittest.TestCase):
 """Runs the REAL CLI against http://127.0.0.1:9 only, with fake creds, in a temp HOME. No AWS_PROFILE."""
 @classmethod
 def setUpClass(cls):
  cls.tmp=tempfile.TemporaryDirectory(); cls.t=P(cls.tmp.name).resolve(); (cls.t/'config').write_text('[default]\nregion = eu-north-1\n'); (cls.t/'credentials').write_text('[default]\naws_access_key_id = AKIAFAKEFAKEFAKEFAKE\naws_secret_access_key = fakefakefakefakefakefakefakefakefakefake\n')
  cls.env={'HOME':str(cls.t),'AWS_CONFIG_FILE':str(cls.t/'config'),'AWS_SHARED_CREDENTIALS_FILE':str(cls.t/'credentials')}
  cls.rundir,cls.infra=support.make_run()
  cls.aws=c.Aws(cls.infra,profile=None,env_extra=cls.env,extra_args=['--endpoint-url','http://127.0.0.1:9'],config_path=cls.t/'config')
  fx=lifecycle.Lifecycle(); fx.setUp(); sim,st,ctl=fx.make(); ctl.initialize(); sim.owner=st.d['owner']; assert ctl.run(); fx.doCleanups(); cls.shapes=sim.shapes
 @classmethod
 def tearDownClass(cls): cls.tmp.cleanup()
 def test_environment_is_sandboxed(self):
  env=self.aws.environ(); self.assertNotIn('AWS_PROFILE',env); self.assertEqual(env['AWS_SHARED_CREDENTIALS_FILE'],str(self.t/'credentials')); self.assertNotIn('--profile',self.aws.command('sts','x')); self.assertIn('http://127.0.0.1:9',self.aws.command('sts','x'))
 def test_every_payload_shape_reaches_connection_stage(self):
  seen={}
  for svc,op,args,payload in self.shapes:
   if payload is not None: seen.setdefault((svc,op),(args,payload))
  need={('cloudformation','describe-stacks'),('cloudformation','create-stack'),('cloudformation','describe-stack-events'),('cloudformation','delete-stack'),('ec2','describe-instances'),('ec2','get-console-output'),('ec2','describe-volumes'),('ec2','describe-security-groups'),('ec2','describe-network-interfaces'),('s3api','head-bucket'),('s3api','create-bucket'),('s3api','get-bucket-tagging'),('s3api','list-objects-v2'),('s3api','delete-object'),('s3api','delete-bucket'),('s3api','head-object'),('s3api','get-public-access-block'),('s3api','get-bucket-encryption'),('s3api','get-bucket-ownership-controls'),('s3api','get-bucket-versioning')}
  self.assertLessEqual(need,set(seen)); self.assertTrue(any(op=='describe-instances' and 'Filters' in p for (s,op),(a,p) in seen.items()))
  self.assertIn('TemplateBody',seen[('cloudformation','create-stack')][1])
  for (svc,op),(args,payload) in sorted(seen.items()):
   with self.subTest(f'{svc}:{op}'),self.assertRaises(c.CloudError) as cm: self.aws.call(svc,op,args,payload)
   e=cm.exception; self.assertNotEqual(e.code,'ParamValidation',e.detail); self.assertIn('Could not connect to the endpoint URL',e.detail); self.assertEqual(list(self.infra.glob('.input-*')),[])
 def test_dummy_create_stack_template(self):
  p={'StackName':'ft-llm-k8s-20261124t1430z','TemplateBody':json.dumps({'AWSTemplateFormatVersion':'2010-09-09','Resources':{'W':{'Type':'AWS::SQS::Queue'}}}),'Parameters':[{'ParameterKey':'Delivery','ParameterValue':'v'}]}
  with self.assertRaises(c.CloudError) as cm: self.aws.call('cloudformation','create-stack',(),p)
  self.assertNotEqual(cm.exception.code,'ParamValidation'); self.assertIn('Could not connect',cm.exception.detail)
 def test_legacy_dev_stdin_form_is_param_validation(self):
  payload={'StackName':'ft-llm-k8s-20261124t1430z'}; cmd=self.aws.command('cloudformation','describe-stacks',(),'/dev/stdin'); self.assertIn('file:///dev/stdin',cmd)
  r=subprocess.run(cmd,input=json.dumps(payload).encode(),capture_output=True,env=self.aws.environ(),timeout=60); err=r.stderr.decode()
  self.assertNotEqual(r.returncode,0); self.assertIn("Error parsing parameter 'cli-input-json': Invalid JSON",err)  # older CLIs omit the 'ParamValidation' prefix
 def test_legacy_dash_form_also_fails(self):
  cmd=self.aws.command('cloudformation','describe-stacks')+['--cli-input-json','-']; r=subprocess.run(cmd,input=b'{"StackName":"x"}',capture_output=True,env=self.aws.environ(),timeout=60); self.assertNotEqual(r.returncode,0); self.assertNotIn('Could not connect',r.stderr.decode())
if __name__=='__main__': unittest.main()
