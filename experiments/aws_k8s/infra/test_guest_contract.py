"""Cross-check: every stage marker and record name the guest can emit is recognised by the controller.

Guards against the guest and infra drifting apart (an unrecognised FTK8S_ERROR stage would not
fail the run fast; an unrecognised record name would be dropped from decision state)."""
import pathlib, re, unittest
import controller as c

GUEST = pathlib.Path(__file__).resolve().parent.parent / 'guest'
ARMS = ('healthy', 'recompute', 'restore')


def sources():
    return {p.name: p.read_text() for p in GUEST.glob('*.py') if not p.name.startswith('test_')}


class GuestContract(unittest.TestCase):
    def test_every_stage_marker_is_recognised(self):
        stages = set(ARMS)
        for text in sources().values():
            stages |= set(re.findall(r"FTK8S_STAGE:([a-z0-9]+)", text))
        stages |= set(re.findall(r"mark\s+([a-z]+)", (GUEST / 'bootstrap.sh').read_text()))
        stages |= set(re.findall(r"stage=([a-z]+)", (GUEST / 'bootstrap.sh').read_text()))
        self.assertTrue({'calibrate', 'healthy', 'restore'} <= stages, stages)
        for s in sorted(stages):
            self.assertEqual(c.console(f'FTK8S_STAGE:{s}'), [f'FTK8S_STAGE:{s}'], s)
            self.assertEqual(c.console(f'FTK8S_ERROR:{s}:1:42'), [f'FTK8S_ERROR:{s}:1:42'], s)

    def test_every_record_name_is_recognised(self):
        names = set()
        for text in sources().values():
            for n in re.findall(r"record\('([a-z][a-z0-9-]+)'(\+gate)?", text):
                names |= ({n[0] + g for g in ('overhead', 'recompute')} if n[1] else {n[0]})
            for suffix in re.findall(r"record\(arm\+'-([a-z0-9-]+)'", text):
                names |= {f'{a}-{suffix}' for a in ARMS}
        names.discard('a-record')  # docstring example, not an emitted record
        self.assertTrue({'overhead-acceptance', 'evidence-digest', 'metrics-inputs', 'reference-calibration', 'idle-pod-release-overhead'} <= names, names)
        for n in sorted(names):
            self.assertTrue(c.EVENT.fullmatch(n), f'controller EVENT regex rejects guest record {n!r}')


if __name__ == '__main__':
    unittest.main()
