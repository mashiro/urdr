import unittest

from server_timing import overlap, split


class Timing(unittest.TestCase):
    def test_union_clips_overlapping_syncs(self):
        self.assertEqual(overlap(10, 25, [(9, 13), (11, 16), (20, 28)]), 11)
        self.assertEqual(overlap(10, 25, [(25, 35)]), 0)

    def test_split_rejects_clock_inversion(self):
        self.assertEqual(split([10, 20, 20, 32]), [10, 0, 12])
        self.assertIsNone(split([10, 20, 19, 32]))

    def test_join_requires_unique_edge_and_excludes_resolver(self):
        from server_timing import Trace

        t = Trace()
        t.links["batch"].update(["resolver", "a", "b"])
        t.points["resolver"]["Resolver.resolveBatch.Before"] = 22
        for child in "ab":
            t.points[child]["TLog.tLogCommit.AfterTLogCommit"] = 23
            t.points[child]["TLog.tLogCommit.After"] = 30
        self.assertEqual(set(t.logs("batch")), {"a", "b"})
        with self.assertRaises(ValueError):
            t.only("batch")

    def test_start_exposure_is_half_open(self):
        from server_timing import active

        spans = [(10, 20), (25, 32)]
        self.assertTrue(active(10, spans))
        self.assertFalse(active(20, spans))
        self.assertFalse(active(24, spans))
        self.assertTrue(active(31, spans))

    def test_log_wait_must_be_inside_push(self):
        from server_timing import Trace

        t = Trace()
        t.samples["cart"] = (0, 100, 101)
        for parent, child in zip(("cart", "root", "tx"), ("root", "tx", "batch")):
            t.links[parent].add(child)
        t.points["tx"].update(
            {
                "NativeAPI.commit.Before": 1,
                "CommitProxyServer.batcher": 2,
                "NativeAPI.commit.After": 90,
            }
        )
        for field, tick in zip(
            (
                "Before",
                "GettingCommitVersion",
                "GotCommitVersion",
                "AfterResolution",
                "AfterStoreCommits",
                "AfterLogPush",
                "AfterReportRawCommittedVersion",
            ),
            (5, 6, 7, 8, 10, 70, 75),
        ):
            t.points["batch"]["CommitProxyServer.commitBatch." + field] = tick
        for i in range(3):
            t.links["batch"].add(i)
            t.host[i] = i
            t.points[i]["TLog.tLogCommit.AfterTLogCommit"] = 12
            t.points[i]["TLog.tLogCommit.After"] = 68 + i
        t.intervals = t.sync
        t.children = set()
        t.sync[2, "logqueue"].append((15, 25))
        row = t.path("cart")
        self.assertEqual((row["batch"], row["push"], row["queue"]), (3, 60, 10))
        self.assertEqual((row["version"], row["resolution"]), (1, 1))
        t.points[0]["TLog.tLogCommit.After"] = 70
        self.assertEqual(t.path("cart")["queue"], 10)
        t.points[0]["TLog.tLogCommit.After"] = 71
        with self.assertRaises(ValueError):
            t.path("cart")
