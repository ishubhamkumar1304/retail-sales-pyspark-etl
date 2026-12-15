import io
import json
import unittest
from unittest.mock import Mock

from azure_function.trigger import submit


class JobTriggerTest(unittest.TestCase):
    def test_stable_batch_key_and_submission(self):
        opener = Mock(side_effect=lambda *a, **kw: io.BytesIO(b'{"run_id":123}'))
        args = ("batch-1", "https://adb-example.azuredatabricks.net", "test-token", "42", opener)
        self.assertEqual(submit(*args)["run_id"], 123)
        submit(*args)
        first, second = [call.args[0] for call in opener.call_args_list]
        self.assertTrue(first.full_url.endswith("/api/2.2/jobs/run-now"))
        self.assertEqual(first.data, second.data)
        self.assertEqual(len(json.loads(first.data)["idempotency_token"]), 64)

    def test_reject_untrusted_host_before_network(self):
        opener = Mock()
        with self.assertRaises(RuntimeError):
            submit("batch-1", "https://example.org", "test-token", "42", opener)
        opener.assert_not_called()


if __name__ == "__main__":
    unittest.main()
