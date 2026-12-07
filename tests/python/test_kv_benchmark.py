import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "experiments"))
from kv_benchmark import configurations, subset
from run import ROOT, Topology, process_command


class KvCampaignTest(unittest.TestCase):
    @staticmethod
    def jobs(mode, **changes):
        options = dict(workload=mode, locks=10_000, smoke=False, distributions=None, depth=None,
                       key_bytes=None, value_bytes=None, get_percent=None)
        options.update(changes)
        return list(configurations(SimpleNamespace(**options)))

    def test_flat_matrix_and_all_participants(self):
        jobs = self.jobs("flat")
        topology = Topology.load(ROOT / "experiments/topologies/apt13.json")
        points = set()
        for hosts, suite, case in jobs:
            window = hosts * case["workers"] * case["outstanding"]
            points.add((hosts, case["distribution"], case["backend"], window))
            self.assertEqual(suite["read_atomic_depth"], 4)
            self.assertEqual((case["kv_get_percent"], case["key_bytes"], case["value_bytes"]), (50, 16, 100))
            topo = subset(topology, hosts)
            for node in topo.nodes:
                argv = process_command(topo, node, suite, case)
                self.assertIn("--kv-get-percent=50", argv)
                self.assertIn("--read-atomic-depth=4", argv)
                if case["backend"] == "declock":
                    self.assertIn("--memory-nodes=1,2,3", argv)
        self.assertEqual(len(points), 112)

    def test_twitter_profiles_and_windows(self):
        jobs = self.jobs("twitter")
        self.assertEqual(len(jobs), 128)
        for hosts, suite, case in jobs:
            self.assertEqual(suite["locks"], 100_000)
            expected = (65, 414) if case["distribution"] == "twitter14" else (89, 9213)
            self.assertEqual((case["kv_get_percent"], case["key_bytes"] + case["value_bytes"]), expected)
            self.assertEqual(case["outstanding"], 2)
            self.assertEqual(suite["duration_seconds"], 2)
            if case["backend"] == "declock":
                self.assertEqual(suite["memory_shards"], 1)
        self.assertEqual({s["read_atomic_depth"] for _, s, _ in self.jobs("twitter", depth=4)}, {4})

    def test_get_only_and_set_only(self):
        jobs = self.jobs("flat", smoke=True, locks=1000, get_percent=[0, 100], key_bytes=64, value_bytes=8192)
        self.assertEqual({c["kv_get_percent"] for _, _, c in jobs}, {0, 100})
        for _, _, c in jobs:
            if c["backend"] == "handoff":
                self.assertEqual(c["handoff_read_percent"], c["kv_get_percent"])
