import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from inspectqueue.store import Queue, Conflict
from inspectqueue.worker import once, validate


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = 100.0
        self.queue = Queue(Path(self.temp.name) / "queue.sqlite3", clock=lambda: self.now)
        self.payload = validate({"asset": "Panel", "readings": [1, 2, 3]})

    def test_idempotency(self):
        a = self.queue.submit("one", self.payload)
        b = self.queue.submit("one", self.payload)
        self.assertEqual(a["id"], b["id"])
        with self.assertRaises(Conflict):
            self.queue.submit("one", {"different": True})

    def test_process(self):
        job = self.queue.submit("one", self.payload)
        self.assertTrue(once(self.queue))
        done = self.queue.get(job["id"])
        self.assertEqual(done["status"], "completed")
        self.assertEqual(done["result"]["mean"], 2)
        self.assertFalse(once(self.queue))

    def test_retry(self):
        job = self.queue.submit("one", {**self.payload, "fail_first": True})
        once(self.queue)
        self.assertEqual(self.queue.get(job["id"])["status"], "queued")
        self.assertFalse(once(self.queue))
        self.now += 2
        once(self.queue)
        self.assertEqual(self.queue.get(job["id"])["attempts"], 2)
        self.assertEqual(self.queue.get(job["id"])["status"], "completed")

    def test_expired_lease_cannot_complete(self):
        job = self.queue.submit("one", self.payload, max_attempts=2)
        claim = self.queue.claim(lease=5)
        self.now += 6
        self.assertFalse(self.queue.finish(job["id"], claim["token"], result={}))
        second = self.queue.claim(lease=5)
        self.assertNotEqual(claim["token"], second["token"])
        self.now += 6
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.get(job["id"])["status"], "failed")

    def test_concurrent_claims(self):
        for i in range(12):
            self.queue.submit(str(i), self.payload)
        with ThreadPoolExecutor(max_workers=8) as pool:
            claims = list(pool.map(lambda _: self.queue.claim(), range(16)))
        ids = [c["id"] for c in claims if c]
        self.assertEqual(len(ids), 12)
        self.assertEqual(len(set(ids)), 12)

    def test_invalid_payload(self):
        with self.assertRaises(ValueError):
            validate({"asset": "Panel", "readings": [float("nan")]})

