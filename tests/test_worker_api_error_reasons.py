import unittest

import trail_worker as worker


class WorkerApiErrorReasonTests(unittest.TestCase):
    def test_nested_http_status_without_message(self):
        inner = RuntimeError("sensitive response")
        inner.status_code = 429
        outer = RuntimeError("sensitive wrapper")
        outer.__cause__ = inner
        self.assertEqual(worker.worker_api_error_reason(outer), "RuntimeError:http_429")

    def test_counts_reasons_in_timing_payload(self):
        cache = {"run_monotonic_started_at": 1}
        worker.record_worker_api_timing(cache, "info", "all_mids", 0.1, True, "TimeoutError")
        worker.record_worker_api_timing(cache, "info", "all_mids", 0.2, True, "RuntimeError:http_429")
        worker.record_worker_api_timing(cache, "info", "all_mids", 0.3)
        method = worker.worker_api_stats_payload(cache)["methods"][0]
        self.assertEqual(method["errors"], 2)
        self.assertEqual(method["error_reasons"], {"TimeoutError": 1, "RuntimeError:http_429": 1})
