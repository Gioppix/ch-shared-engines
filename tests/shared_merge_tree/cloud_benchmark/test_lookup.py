"""A wrong answer during the warm-up must fail the hot lookup."""

import unittest
from unittest.mock import Mock, patch

from run import Session


class HotLookup(unittest.TestCase):
    def measure(self, errors):
        session = Session.__new__(Session)
        session.classes = {"lookup_hot": {"clients": [32], "rounds_per_session": 1, "seconds": 30}}
        session.sides = {"ours": Mock(), "cloud": Mock()}
        session.prepare_lookup = Mock(return_value=100)
        session.rehearsal, session.done, session.seed = False, set(), 1
        session.server_times = Mock(return_value=([2.0], {"1": 1}))
        session.write = Mock()

        def loop(clients, phases, step):
            self.assertEqual(phases, [10, 30])
            return [([100.0], errors, 10), ([3.0], [], 30)]

        with patch("run.closed_loop_in_processes", loop):
            session.lookup_hot()
        return session.write.call_args.args[0][0]["results"]["ours"][0]

    def test_failed_warmup(self):
        result = self.measure(["wrong answer for 17"])
        self.assertIsNone(result["value"])
        self.assertEqual(result["invalid"], "failed: lookup warm-up: wrong answer for 17")

    def test_successful_warmup_is_not_timed(self):
        result = self.measure([])
        self.assertIsNone(result["invalid"])
        self.assertEqual(result["value"], 2.0)
        self.assertEqual(result["client_p50"], 3.0)
        self.assertEqual(result["count"], 1)


if __name__ == "__main__":
    unittest.main()
