import base64, json, unittest
import controller as c
from unittest.mock import patch
import test_lifecycle as lifecycle
class Attempt(unittest.TestCase):
 def test_trials_gate_precedes_archive_creation(self):
  import support
  run,infra=support.make_run()
  with patch.object(c.tarfile,'open',side_effect=AssertionError('archive-before-trials')):
   with self.assertRaisesRegex(c.Guard,'missing-trial-inputs'):c.pack(infra,'0'*64,infra)
 def test_version_drift_blocks_staging_deletes(self):
  fixture=lifecycle.Lifecycle();self.addCleanup(fixture.doCleanups);sim,st,ctl=fixture.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();orig=sim.call
  def call(s,o,*args):return {'Status':'Enabled'} if o=='get-bucket-versioning' else orig(s,o,*args)
  with patch.object(sim,'call',call),self.assertRaisesRegex(c.Guard,'bucket-versioning'):ctl.dropbucket()
  self.assertNotIn('delete-object',sim.calls);self.assertNotIn('delete-bucket',sim.calls)
 def test_automatic_controller_never_starts_aws_at_deadline(self):
  fixture=lifecycle.Lifecycle();self.addCleanup(fixture.doCleanups);sim,st,ctl=fixture.make();fixture.clock=ctl.b.hard
  with self.assertRaisesRegex(c.Guard,'hard-stop'):ctl.identity()
  self.assertEqual(sim.calls,[])
 def test_bounds(self):
  fixture=lifecycle.Lifecycle();self.addCleanup(fixture.doCleanups);sim,st,ctl=fixture.make();b=ctl.b
  self.assertEqual(b.run_id,'ft-llm-k8s-20261124t1430z')
  self.assertEqual(b.hard,c.stamp('2026-11-24T15:30:00+00:00'))
  self.assertEqual(b.hard-b.start,3600)
  self.assertEqual(b.hard-b.clean,900)
  self.assertEqual(b.sha256,c.digest(b.path.read_bytes()))
 def test_duplicate_json_keys_and_nonstandard_values(self):
  for line in ('{"healthy-stream":{"match":false,"match":true}}','{"healthy-stream":{"match":true,"ids":[NaN]}}'):
   self.assertEqual(list(c.evidence('FTK8S_DATA:'+line)),[])
 def test_conflicting_evidence_is_not_done(self):
  fixture=lifecycle.Lifecycle();self.addCleanup(fixture.doCleanups); sim,st,ctl=fixture.make();ctl.initialize();sim.owner=st.d['owner'];orig=sim.call
  def call(s,o,*args):
   if o=='get-console-output':return {'Output':'FTK8S_DATA:{"healthy-stream":{"match":false}}\nFTK8S_DATA:{"healthy-stream":{"match":true}}\nFTINFRA_DONE'}
   return orig(s,o,*args)
  sim.call=call;self.assertFalse(ctl.run());self.assertTrue(st.d['guest_evidence_conflict']);self.assertTrue(st.d['clean'])
 def test_unobserved_creates_do_not_prove_absence(self):
  fixture=lifecycle.Lifecycle();self.addCleanup(fixture.doCleanups);sim,st,ctl=fixture.make();ctl.initialize();sim.owner=st.d['owner'];ctl.stage();ctl.create();sim.stack='DELETE_COMPLETE';orig=sim.call
  def call(s,o,*args):
   if o=='describe-stack-events':return {'StackEvents':[]}
   return orig(s,o,*args)
  sim.call=call;self.assertFalse(ctl.dropstack());self.assertFalse(st.d['exact_attached_ids_verified'])
 def test_bounds_change_refused_for_run_and_cleanup(self):
  fixture=lifecycle.Lifecycle();self.addCleanup(fixture.doCleanups);sim,st,ctl=fixture.make();ctl.initialize();sim.owner=st.d['owner']
  self.assertEqual(st.d['bounds_sha256'],ctl.b.sha256)
  j=json.loads(ctl.b.path.read_text());j['hard_stop_utc']='2026-11-24T15:31:00+00:00';ctl.b.path.write_text(json.dumps(j))
  with self.assertRaisesRegex(c.Guard,'run-bounds-changed'):ctl.run()
  with self.assertRaisesRegex(c.Guard,'run-bounds-changed'):ctl.cleanup()
  self.assertEqual(sim.calls,[])
if __name__=='__main__':unittest.main()
