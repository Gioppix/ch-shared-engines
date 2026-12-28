"""Offline checks for the counters that accompany benchmark timings."""

import unittest
from unittest.mock import Mock

from run import COUNTERS, Session


class ReadCounters(unittest.TestCase):
    def test_s3_bytes(self):
        side = Mock()
        session = Session.__new__(Session)
        for s3, source in ((65536, 65536), (65536, 32768), (65536, 0), (0, 65536), (0, 0)):
            with self.subTest(s3=s3, source=source):
                row = dict.fromkeys(COUNTERS, 0)
                row.update(id="read", initial=1, server_ms=1, ReadBufferFromS3Bytes=s3, CachedReadBufferReadFromSourceBytes=source)
                side.everywhere.return_value = [row]
                record = {"query_id": "read"}
                session.add_counters(side, [record], "cold")
                self.assertEqual(record["read_from_s3"], s3)
                self.assertEqual(record["counters"]["CachedReadBufferReadFromSourceBytes"], source)


if __name__ == "__main__":
    unittest.main()
