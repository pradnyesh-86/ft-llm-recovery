"""Regression for the 2026-11-25T0445Z stop: builder-written run-config.json must pass the guest validator.

The run stopped at guest preflight (FTK8S_ERROR:preflight) because build_bundle added a fourth key
(coordinator_sha256) that guest/client.apply_config rejects ('run-config shape')."""
import json, pathlib, sys, unittest
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE)); sys.path.insert(0, str(HERE / 'guest'))
import build_bundle, client


class RunConfigContract(unittest.TestCase):
    def test_builder_run_config_passes_guest_validator(self):
        ref = json.loads((HERE / 'guest' / 'client-reference.json').read_text())
        bounds = {'run_id': 'ft-llm-k8s-20261125t0445z'}
        cfg = build_bundle.make_run_config(bounds, ref)
        saved = dict(run_id=client.RUN, namespace=client.NS)
        try:
            out = client.apply_config(json.loads(json.dumps(cfg)))
            self.assertEqual(out['run_id'], bounds['run_id'])
            self.assertEqual(client.NS, 'ft-20261125t0445z')
        finally:
            client.RUN, client.NS = saved['run_id'], saved['namespace']

    def test_extra_key_is_rejected_by_guest(self):
        ref = json.loads((HERE / 'guest' / 'client-reference.json').read_text())
        cfg = dict(build_bundle.make_run_config({'run_id': 'ft-llm-k8s-20261125t0445z'}, ref), coordinator_sha256='0' * 64)
        with self.assertRaises(RuntimeError):
            client.apply_config(cfg)


if __name__ == '__main__':
    unittest.main()
