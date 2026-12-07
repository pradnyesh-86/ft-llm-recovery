"""Offline tests for c0._release_survivor 409 handling (20261129T1134Z-final-long512)."""
import unittest
from unittest import mock
import c0


class FakeResp:
    def __init__(self, status): self.status = status
    def read(self, n): return b'{"kind":"Status","reason":"Conflict"}'


class FakeAPI:
    status = 200
    def __init__(self, *a, **k): pass
    def connect(self): pass
    def request(self, *a): pass
    def getresponse(self): return FakeResp(FakeAPI.status)
    def close(self): pass


B = {'uid': '11111111-1111-4111-8111-111111111111', 'name': 'decode-b-u0-00'}


class Release(unittest.TestCase):
    def run_release(self, status, uid_now):
        FakeAPI.status = status; recs = {}
        with mock.patch.object(c0.client, 'PrivateAPI', FakeAPI), mock.patch.object(c0.client, 'NS', 'ns'), \
             mock.patch.object(c0, 'kub', lambda *a: uid_now), \
             mock.patch.object(c0, 'record', lambda k, v: recs.__setitem__(k, v)):
            c0._release_survivor(dict(B))
        return recs['decode-b-u0-00-release']

    def test_409_original_gone_accepted(self):
        r = self.run_release(409, '')
        self.assertEqual(r['status'], 409); self.assertIsNone(r['uid_now']); self.assertIn('Conflict', r['body'])

    def test_409_replaced_by_other_uid_accepted(self):
        r = self.run_release(409, '22222222-2222-4222-8222-222222222222')
        self.assertEqual(r['uid_now'], '22222222-2222-4222-8222-222222222222')

    def test_409_same_uid_fails_closed(self):
        with self.assertRaises(RuntimeError): self.run_release(409, B['uid'])

    def test_other_status_fails_closed(self):
        with self.assertRaises(RuntimeError): self.run_release(500, '')

    def test_200_ok(self):
        self.assertEqual(self.run_release(200, '')['status'], 200)


if __name__ == '__main__':
    unittest.main()
