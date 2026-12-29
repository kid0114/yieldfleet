"""Basic operator checks for deterministic election and replication."""

import copy
import pathlib
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.cluster import Cluster


class ProtocolBasicTests(unittest.TestCase):
    def test_three_node_election_and_replication(self):
        cluster = Cluster(("A", "B", "C"), seed=3)
        leader = cluster.run_until_leader(60)
        self.assertIsNotNone(leader)
        index = cluster.submit({"set": "x", "value": 7}, leader)
        self.assertEqual(index, 1)
        self.assertTrue(cluster.run_until_committed(leader, index, 60))
        cluster.run(16)
        expected = [{"set": "x", "value": 7}]
        for node_id in cluster.node_ids:
            self.assertEqual(cluster.committed_commands(node_id), expected)

    def test_five_node_failover_commits_new_command(self):
        cluster = Cluster(("A", "B", "C", "D", "E"), seed=2)
        first = cluster.run_until_leader(60)
        self.assertIsNotNone(first)
        first_index = cluster.submit("before", first)
        self.assertTrue(cluster.run_until_committed(first, first_index, 60))
        cluster.run(12)
        cluster.crash(first)
        second = cluster.run_until_leader(120)
        self.assertIsNotNone(second)
        self.assertNotEqual(first, second)
        second_index = cluster.submit("after", second)
        self.assertIsNotNone(second_index)
        self.assertTrue(cluster.run_until_committed(second, second_index, 80))
        cluster.run(80)
        for node_id in cluster.node_ids:
            if node_id != first:
                self.assertEqual(cluster.committed_commands(node_id), ["before", "after"])

    def test_delayed_traffic_preserves_committed_history(self):
        cluster = Cluster(("A", "B", "C"), seed=1)
        leader = cluster.node("A")
        leader.current_term = 2
        leader.voted_for = "A"
        leader.role = "leader"
        leader.leader_id = "A"
        leader.next_index = {"B": 1, "C": 1}
        leader.match_index = {"A": 0, "B": 0, "C": 0}
        leader._persist()
        for node_id in ("B", "C"):
            cluster.node(node_id).current_term = 2
            cluster.node(node_id)._persist()

        def deliver(source, destination, kind):
            messages = cluster.scheduler.pending(source, destination, kind)
            self.assertTrue(messages)
            cluster.scheduler.deliver_message(messages[0].message_id)

        leader.client_command("x", cluster.scheduler)
        original = cluster.scheduler.pending("A", "B", "AppendEntries")[0]
        delayed_payload = copy.deepcopy(original.payload)
        deliver("A", "B", "AppendEntries")
        deliver("B", "A", "AppendEntriesResponse")
        deliver("A", "C", "AppendEntries")
        deliver("C", "A", "AppendEntriesResponse")
        leader.client_command("y", cluster.scheduler)
        deliver("A", "B", "AppendEntries")
        deliver("B", "A", "AppendEntriesResponse")
        deliver("A", "C", "AppendEntries")
        deliver("C", "A", "AppendEntriesResponse")
        self.assertEqual(leader.commit_index, 2)
        leader.broadcast_append(cluster.scheduler)
        deliver("A", "B", "AppendEntries")
        self.assertEqual(cluster.committed_commands("B"), ["x", "y"])
        cluster.scheduler.send("A", "B", "AppendEntries", delayed_payload)
        deliver("A", "B", "AppendEntries")
        self.assertEqual(cluster.committed_commands("B"), ["x", "y"])


if __name__ == "__main__":
    unittest.main()
