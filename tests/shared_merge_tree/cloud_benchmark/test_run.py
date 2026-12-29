"""Offline checks for the counters that accompany benchmark timings, and for the choice of the replicas."""

import unittest
from unittest.mock import Mock

from connection import CannotMeasure, ClickHouseError, Side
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


class Replicas(unittest.TestCase):
    def session(self, leads_to):
        """The connection with the number `index` leads to the replica leads_to(index)."""
        side = Side.__new__(Side)
        side.name, side.replicas, side.connect, side.replica_of = "cloud", 3, lambda index=0: index, leads_to
        session = Session.__new__(Session)
        session.sides, session.seed = {"ours": side, "cloud": side}, 1
        return session

    def test_balancer(self):
        self.session(lambda index: index % 3 + 1).check_replicas()
        self.session(lambda index: 1 if index < 50 else index % 3 + 1).check_replicas()

    def test_balancer_with_one_replica(self):
        session = self.session(lambda _: 1)
        with self.assertRaises(CannotMeasure):
            session.check_replicas()
        # It may not become "failed by cloud", because then the item would be left out of the class.
        self.assertFalse(issubclass(CannotMeasure, ClickHouseError))
        with self.assertRaises(CannotMeasure):
            session.alternate(Mock(sample=lambda names, _: names), lambda side: side.connect_to(lambda number: number == 2))


if __name__ == "__main__":
    unittest.main()
