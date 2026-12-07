"""Offline tests for metrics.py.  ALL FIXTURES BELOW ARE SYNTHETIC (hand-built numbers, not measurements).

Run:  cd experiments/aws_k8s && /usr/bin/python3 -BS test_metrics.py -v
"""
import contextlib, copy, hashlib, io, json, pathlib, subprocess, sys, tempfile, unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import metrics

REF = json.loads((HERE / 'guest/client-reference.json').read_text())['expected_output']
T0 = 1_795_000_000_000_000_000  # SYNTHETIC delete time (ns)
S = 10 ** 9


def synthetic_records(rto_server=(9.0, 4.5), rto_client=(9.2, 4.6), direct_e2e=3.0, coord_e2e=3.03, n=5):
    """A complete, internally consistent SYNTHETIC record set (what the guest would emit)."""
    r = {}
    sent = {'recompute': T0, 'restore': T0 + 100 * S}
    kv = {'recompute': {'checkpoint_bytes': 0, 'published_unix_ns': None, 'imported_unix_ns': None, 'first_forward_unix_ns': T0 + 8 * S, 'prefix_recomputed_unix_ns': T0 + 8 * S - 1, 'dest_request_unix_ns': T0 + 4 * S,
                       'retention_s': 0, 'retention_byte_seconds': 0, 'restore_s': None, 'recompute_s': (8 * S - 1 - 4 * S) / 1e9, 'recomputed_positions': 13},
          'restore': {'checkpoint_bytes': 1_000_000, 'published_unix_ns': T0 + 99 * S, 'imported_unix_ns': T0 + 103 * S, 'first_forward_unix_ns': T0 + 103 * S + S // 2,
                      'retention_s': 4.0, 'retention_byte_seconds': 4_000_000.0, 'restore_s': 0.5, 'recompute_s': None, 'recomputed_positions': 0}}
    arms = {'healthy': {'tokens': 20, 'match': True}}
    for k, arm in enumerate(('recompute', 'restore')):
        first = sent[arm] + int(rto_server[k] * S); tok4 = sent[arm] + int(rto_client[k] * S)
        r[arm + '-fault-receipt'] = {'pod_uid': 'old-' + arm, 'name': 'decode-a-' + arm, 'delete_sent_unix_ns': sent[arm], 'status': 202, 'gone_unix_ns': sent[arm] + S, 'container_id': 'containerd://' + 'a' * 64}
        r[arm + '-recovery-observation'] = {'epoch_from': 1, 'epoch_to': 2, 'fence_count': 1, 'fence_unix_ns': sent[arm] + 1, 'attempt_failed_reason': 'upstream_transport', 'attempt_failed_unix_ns': sent[arm] + 1,
                                            'old_uid': 'old-' + arm, 'replacement_uid': 'new-' + arm, 'first_replacement_unix_ns': first, 'delete_sent_unix_ns': sent[arm], 'accepted_initial': 4, 'accepted_replacement': 16, 'accepted_total': 20}
        times = [sent[arm] - (4 - i) * S // 10 for i in range(4)] + [tok4 + i * S // 10 for i in range(16)]
        r[arm + '-token-times'] = {'token_unix_ns': times, 'request_unix_ns': sent[arm] - S, 'done_unix_ns': times[-1] + 1}
        arms[arm] = {'delete_sent_unix_ns': sent[arm], 'old_uid': 'old-' + arm, 'replacement_uid': 'new-' + arm, 'first_replacement_unix_ns': first, 'client_token4_unix_ns': tok4, 'kv': kv[arm]}
    r['healthy-token-times'] = {'token_unix_ns': [T0 - 50 * S + i for i in range(20)], 'request_unix_ns': T0 - 51 * S, 'done_unix_ns': T0 - 49 * S}
    for arm in ('healthy', 'recompute', 'restore'):
        r[arm + '-stream'] = {'match': True, 'first_divergence': None, 'ids': list(REF), 'finish': 1, 'done': 1, 'response_id': 'cmpl-x', 'protocol': 'complete'}
        r[arm + '-acceptance'] = {'pass': True, 'reference_match': True, 'finish': 1, 'done': 1, 'tokens': 20, 'response_id': 'cmpl-x'}
    rows = []
    for i in range(n):
        d = 3.0 + 0.01 * i
        rows.append({'path': 'direct', 'i': i, 'match': True, 'ttft_s': 1.0, 'e2e_s': round(direct_e2e + 0.01 * i, 6), 'tokens_per_s': round(20 / (direct_e2e + 0.01 * i), 6)})
        rows.append({'path': 'coordinator', 'i': i, 'match': True, 'ttft_s': 1.01, 'e2e_s': round(coord_e2e + 0.01 * i, 6), 'tokens_per_s': round(20 / (coord_e2e + 0.01 * i), 6)})
    r['healthy-path-observation'] = {'complete': True, 'n_per_path': 5, 'rows': rows, 'warmup': []}
    sha = hashlib.sha256(json.dumps(REF).encode()).hexdigest()
    r['reference-calibration'] = {'pass': True, 'ids': list(REF), 'coordinator_ids': list(REF), 'sha256': sha, 'direct_vs_coordinator_divergence': None,
                                  'pinned_first_divergence': None, 'pinned_reference_ids': list(REF), 'platform': 'x86_64'}
    r['metrics-inputs'] = {'complete': True, 'run_id': 'aws-k8s-synthetic', 'namespace': 'ft-synthetic', 'reference_sha256': hashlib.sha256(json.dumps(REF).encode()).hexdigest(),
                           'reference_ids': list(REF), 'clock': metrics.CLOCK, 'arms': arms, 'overhead': {'complete': True, 'n_per_path': 5}}
    r['summary'] = {'pass': True}
    return finish(r)


def finish(r):
    r = {k: v for k, v in r.items() if k != 'evidence-digest'}
    r['evidence-digest'] = metrics.digest_of_records(r)
    return r


def write(path, records, extra_lines=()):
    with open(path, 'w') as f:
        for k, v in records.items():
            f.write(json.dumps({k: v}) + '\n')
        for l in extra_lines:
            f.write(l + '\n')


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.dir = pathlib.Path(self.tmp.name); self.data = self.dir / 'guest-data.jsonl'; self.out = self.dir / 'out'

    def run_cli(self, records=None, extra=(), args=()):
        if records is not None:
            write(self.data, records, extra)
        err = io.StringIO(); o = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(o):
            rc = metrics.main(['--guest-data', str(self.data), '--out-dir', str(self.out), *args])
        return rc, err.getvalue()

    def metrics_json(self):
        return json.loads((self.out / 'metrics.json').read_text())


class Pass(Base):
    def test_full_synthetic_run(self):
        rc, err = self.run_cli(synthetic_records()); self.assertEqual((rc, err), (0, ''))
        m = self.metrics_json()
        self.assertEqual(m['arms']['recompute']['rto']['rto_server_s'], 9.0); self.assertAlmostEqual(m['arms']['recompute']['rto']['rto_client_s'], 9.2, 9)
        self.assertEqual(m['arms']['restore']['rto']['rto_server_s'], 4.5); self.assertAlmostEqual(m['arms']['restore']['rto']['rto_client_s'], 4.6, 9)
        self.assertEqual(m['targets']['rto']['status'], 'met'); self.assertEqual(m['targets']['overhead']['status'], 'met')
        self.assertTrue(m['evidence']['digest_checked']); self.assertTrue(m['arms']['healthy']['correctness']['pass'])
        k = m['arms']['restore']['kv_cost']; self.assertEqual((k['checkpoint_bytes'], k['retention_byte_seconds']), (1_000_000, 4_000_000.0)); self.assertAlmostEqual(k['restore_s'], 0.5, 9)
        k = m['arms']['recompute']['kv_cost']; self.assertEqual((k['checkpoint_bytes'], k['retention_byte_seconds']), (0, 0)); self.assertAlmostEqual(k['recompute_s'], 4.0, 6)
        ov = m['overhead']; self.assertEqual(ov['n_measured'], {'direct': 5, 'coordinator': 5, 'coordinator_noaudit': 0})
        self.assertEqual(m['targets']['overhead_noaudit']['status'], 'insufficient data')
        # e2e direct = 3.00..3.04 (mean 3.02), coordinator = 3.03..3.07 (mean 3.05): +0.9934% ; ttft 1.0 -> 1.01 = +1%
        self.assertAlmostEqual(ov['overhead_pct']['e2e_s'], (3.05 - 3.02) / 3.02 * 100, 6); self.assertAlmostEqual(ov['overhead_pct']['ttft_s'], 1.0, 9)
        self.assertGreater(ov['overhead_pct']['tokens_per_s'], 0)
        s = (self.out / 'summary.md').read_text(); self.assertIn('9.000000', s); self.assertIn('4.500000', s); self.assertIn('**met**', s)

    def test_cli_subprocess_and_outputs_refuse_overwrite(self):
        write(self.data, synthetic_records())
        cmd = [sys.executable, '-BS', str(HERE / 'metrics.py'), '--guest-data', str(self.data), '--out-dir', str(self.out)]
        self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 0)
        self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)          # no silent overwrite
        self.assertEqual(subprocess.run(cmd + ['--force'], capture_output=True).returncode, 0)

    def test_targets_not_met_are_reported_not_hidden(self):
        rc, _ = self.run_cli(synthetic_records(rto_server=(9.0, 15.0), rto_client=(9.2, 15.2), coord_e2e=3.5)); self.assertEqual(rc, 0)
        m = self.metrics_json(); self.assertEqual(m['targets']['rto']['status'], 'not met'); self.assertEqual(m['targets']['overhead']['status'], 'not met')
        self.assertEqual(self.run_cli(args=['--force', '--strict-targets'])[0], 3)

    def test_rto_exactly_at_threshold_is_not_met(self):
        self.run_cli(synthetic_records(rto_server=(15.0, 4.5), rto_client=(15.0, 4.6))); self.assertEqual(self.metrics_json()['targets']['rto']['status'], 'not met')

    def test_failed_correctness_blocks_rto_met(self):
        r = synthetic_records(); r['restore-stream'] = dict(r['restore-stream'], match=False, first_divergence={'index': 5, 'expected': 1, 'actual': 2}); self.run_cli(finish(r))
        m = self.metrics_json(); self.assertFalse(m['arms']['restore']['correctness']['pass']); self.assertEqual(m['targets']['rto']['status'], 'not met')


class MissingData(Base):
    def test_missing_records_fail_loudly_and_write_nothing(self):
        for name in ('reference-calibration', 'restore-fault-receipt', 'healthy-path-observation', 'recompute-token-times', 'evidence-digest', 'metrics-inputs', 'healthy-acceptance'):
            with self.subTest(missing=name):
                r = synthetic_records(); del r[name]
                if name != 'evidence-digest':
                    r = finish(r)
                rc, err = self.run_cli(r); self.assertEqual(rc, 2); self.assertIn(name, err); self.assertFalse(self.out.exists() and (self.out / 'metrics.json').exists())

    def test_allow_partial_never_reports_met_without_data(self):
        r = synthetic_records(); del r['restore-fault-receipt']; del r['healthy-path-observation']; r = finish(r)
        rc, _ = self.run_cli(r, args=['--allow-partial']); self.assertEqual(rc, 0); m = self.metrics_json()
        self.assertEqual(m['targets']['rto']['status'], 'insufficient data'); self.assertEqual(m['targets']['overhead']['status'], 'insufficient data'); self.assertIsNone(m['arms']['restore']['rto'])
        self.assertIn('no data', (self.out / 'summary.md').read_text())

    def test_too_few_overhead_rows_is_insufficient(self):
        r = synthetic_records(n=4); r['healthy-path-observation']['n_per_path'] = 4; self.run_cli(finish(r)); self.assertEqual(self.metrics_json()['targets']['overhead']['status'], 'insufficient data')

    def test_incomplete_or_mismatching_overhead_is_insufficient(self):
        r = synthetic_records(); r['healthy-path-observation']['complete'] = False; self.run_cli(finish(r)); self.assertEqual(self.metrics_json()['targets']['overhead']['status'], 'insufficient data')
        r = synthetic_records(); r['healthy-path-observation']['rows'][3] = {'path': 'coordinator', 'i': 1, 'match': False}; self.run_cli(finish(r), args=['--force']); self.assertEqual(self.metrics_json()['targets']['overhead']['status'], 'insufficient data')

    def test_unfinished_guest_run_is_rejected(self):
        r = synthetic_records(); r['metrics-inputs']['complete'] = False; rc, err = self.run_cli(finish(r)); self.assertEqual(rc, 2); self.assertIn('complete', err)

    def test_evidence_digest_mismatch_detects_lost_record(self):
        r = synthetic_records(); del r['summary']; rc, err = self.run_cli(r); self.assertEqual(rc, 2); self.assertIn('evidence-digest mismatch', err)


class Conflicts(Base):
    def test_conflicting_duplicate_record(self):
        r = synthetic_records(); alt = dict(r['restore-fault-receipt'], delete_sent_unix_ns=1)
        rc, err = self.run_cli(r, extra=[json.dumps({'restore-fault-receipt': alt})]); self.assertEqual(rc, 2); self.assertIn('CONFLICTING', err)

    def test_identical_duplicates_tolerated_but_can_be_rejected(self):
        r = synthetic_records(); dup = json.dumps({'summary': r['summary']})
        rc, _ = self.run_cli(r, extra=[dup]); self.assertEqual(rc, 0); self.assertEqual(self.metrics_json()['records']['identical_duplicates'], {'summary': 1})
        rc, err = self.run_cli(args=['--force', '--reject-identical-duplicates']); self.assertEqual(rc, 2); self.assertIn('duplicate record', err)

    def test_malformed_lines(self):
        for bad in ('not json', '{"a":{},"b":{}}', '{"a":1}', '{"a":{"x":1,"x":2}}', '{"a":{"x":NaN}}', '[1]'):
            with self.subTest(line=bad):
                rc, err = self.run_cli(synthetic_records(), extra=[bad]); self.assertEqual(rc, 2); self.assertIn('ERROR', err)

    def test_noaudit_series_is_assessed_separately(self):
        # SYNTHETIC: audited coordinator +10% TTFT (not met); audit-off +1% (met).
        r = synthetic_records()
        rows = r['healthy-path-observation']['rows']
        for x in rows:
            if x['path'] == 'coordinator':
                x['ttft_s'] = 1.10
        rows += [{'path': 'coordinator_noaudit', 'i': i, 'match': True, 'ttft_s': 1.01, 'e2e_s': round(3.0 + 0.01 * i, 6), 'tokens_per_s': round(20 / (3.0 + 0.01 * i), 6)} for i in range(5)]
        rc, err = self.run_cli(finish(r)); self.assertEqual(rc, 0, err)
        m = self.metrics_json(); t = m['targets']
        self.assertEqual(t['overhead']['status'], 'not met'); self.assertEqual(t['overhead_noaudit']['status'], 'met')
        self.assertAlmostEqual(m['overhead']['overhead_pct_noaudit']['ttft_s'], 1.0, places=6)
        self.assertEqual(m['overhead']['n_measured']['coordinator_noaudit'], 5)

    def test_reference_must_be_confirmed_by_calibration(self):
        for mutate in (lambda c: c.update(**{'pass': False}), lambda c: c['coordinator_ids'].__setitem__(5, 1), lambda c: c.update(sha256='0' * 64)):
            r = synthetic_records(); mutate(r['reference-calibration']); rc, err = self.run_cli(finish(r)); self.assertEqual(rc, 2); self.assertIn('reference-calibration', err)
        r = synthetic_records(); del r['reference-calibration']; rc, err = self.run_cli(finish(r)); self.assertEqual(rc, 2)

    def test_metrics_inputs_must_agree_with_primary_records(self):
        r = synthetic_records(); r['metrics-inputs']['arms']['recompute']['first_replacement_unix_ns'] += 1; rc, err = self.run_cli(finish(r)); self.assertEqual(rc, 2); self.assertIn('conflicts', err)
        r = synthetic_records(); r['recompute-fault-receipt']['pod_uid'] = 'someone-else'; rc, err = self.run_cli(finish(r), args=['--force']); self.assertEqual(rc, 2); self.assertIn('disagree', err)

    def test_impossible_timestamps_rejected(self):
        r = synthetic_records(rto_server=(-1.0, 4.5)); rc, err = self.run_cli(r); self.assertEqual(rc, 2); self.assertIn('not ordered', err)

    def test_kv_block_must_match_its_own_timestamps(self):
        r = synthetic_records(); r['metrics-inputs']['arms']['restore']['kv']['restore_s'] = 99.0; rc, err = self.run_cli(finish(r)); self.assertEqual(rc, 2); self.assertIn('inconsistent', err)

    def test_prefix_line_form_accepted(self):
        write(self.data, {}); r = synthetic_records()
        self.data.write_text(''.join('FTK8S_DATA:' + json.dumps({k: v}) + '\n' for k, v in r.items())); self.assertEqual(self.run_cli()[0], 0)


class Statistics(unittest.TestCase):
    def test_p95_linear_interpolation(self):
        self.assertAlmostEqual(metrics.percentile([1, 2, 3, 4, 5], 95), 4.8, 12)              # rank 3.8 -> 4 + 0.8*(5-4)
        self.assertAlmostEqual(metrics.percentile([5, 1, 4, 2, 3], 95), 4.8, 12)              # order-independent
        self.assertAlmostEqual(metrics.percentile(list(range(1, 101)), 95), 95.05, 12)        # rank 94.05
        self.assertEqual(metrics.percentile([7], 95), 7); self.assertEqual(metrics.percentile([1, 2], 50), 1.5); self.assertEqual(metrics.percentile([1, 2, 3], 100), 3)
        self.assertRaises(ValueError, metrics.percentile, [], 95)

    def test_stats_fields(self):
        s = metrics.stats([1.0, 2.0, 3.0, 4.0, 5.0])
        self.assertEqual((s['n'], s['mean'], s['median'], s['min'], s['max']), (5, 3.0, 3.0, 1.0, 5.0)); self.assertAlmostEqual(s['p95'], 4.8, 12); self.assertAlmostEqual(s['stdev'], 1.5811388300841898, 12)
        self.assertIsNone(metrics.stats([2.0])['stdev'])

    def test_overhead_pct_signs(self):
        rows = []
        for i in range(5):
            rows += [{'path': 'direct', 'i': i, 'match': True, 'ttft_s': 1.0, 'e2e_s': 2.0, 'tokens_per_s': 10.0}, {'path': 'coordinator', 'i': i, 'match': True, 'ttft_s': 1.1, 'e2e_s': 2.1, 'tokens_per_s': 9.0}]
        ov = metrics.overhead({'healthy-path-observation': {'complete': True, 'n_per_path': 5, 'rows': rows}}, False, [])
        self.assertAlmostEqual(ov['overhead_pct']['ttft_s'], 10.0, 9); self.assertAlmostEqual(ov['overhead_pct']['e2e_s'], 5.0, 9); self.assertAlmostEqual(ov['overhead_pct']['tokens_per_s'], 10.0, 9)  # lower throughput = positive overhead

    def test_duplicate_overhead_row_rejected(self):
        row = {'path': 'direct', 'i': 0, 'match': True, 'ttft_s': 1.0, 'e2e_s': 2.0, 'tokens_per_s': 10.0}; p = []
        metrics.overhead({'healthy-path-observation': {'complete': True, 'n_per_path': 5, 'rows': [row, dict(row)]}}, False, p); self.assertTrue(any('duplicate' in x for x in p))


class GuestDigestCompat(unittest.TestCase):
    def test_guest_and_host_digest_agree(self):
        sys.path.insert(0, str(HERE / 'guest'))
        import client
        with tempfile.TemporaryDirectory() as t:
            out = pathlib.Path(t); recs = {'b-rec': {'z': 1, 'a': [1, 2.5, None, 'x']}, 'a-rec': {'k': {'n': True}}}
            for k, v in recs.items():
                (out / (k + '.json')).write_text(json.dumps(v))
            (out / 'api.sock.txt').write_text('ignored'); (out / 'subdir').mkdir()
            self.assertEqual(client.evidence_digest(out), metrics.digest_of_records(recs))


if __name__ == '__main__':
    unittest.main()
