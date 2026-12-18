import re
import unittest
from pathlib import Path

import p2_stream_worker


class P2WorkerConfigTests(unittest.TestCase):
    def test_service_uses_default_concurrency(self):
        service = (Path(__file__).resolve().parents[1] / "systemd/simple-hyper-p2-stream.service").read_text()
        match = re.search(r"^ExecStart=.*--workers (\d+)$", service, re.MULTILINE)
        self.assertIsNotNone(match)
        self.assertEqual(int(match.group(1)), p2_stream_worker.P2_DEFAULT_WORKERS)
        self.assertEqual(p2_stream_worker.P2_DEFAULT_WORKERS, 6)
