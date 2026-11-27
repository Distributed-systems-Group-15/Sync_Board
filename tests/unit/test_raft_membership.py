import unittest

from synboard.raft import ENTRY_CONFIG, FOLLOWER, LEADER
from synboard.raft.messages import APPEND_ENTRIES, APPEND_ENTRIES_REPLY, REQUEST_VOTE

from .raft_sim import Cluster


def with_node(cluster, leader_id, node_id):
    return dict(cluster[leader_id].members, **{node_id: cluster.info(node_id)})


def without_node(cluster, leader_id, node_id):
    return {peer: info for peer, info in cluster[leader_id].members.items() if peer != node_id}


class AddingNodes(unittest.IsolatedAsyncioTestCase):
    async def test_new_node_gets_the_log_and_joins_the_majority(self):
        c = Cluster()
        await c.elect("n1")
        for i in range(5):
            await c.propose("n1", f"op{i}")

        c.add_node("n4")
        self.assertEqual(c["n4"].members, {})
        accepted, message = c["n1"].propose_membership(with_node(c, "n1", "n4"))
        self.assertTrue(accepted, message)
        self.assertEqual(message, "membership change appended at index 7")
        await c.advance(0.3)

        for node_id in ("n1", "n2", "n3", "n4"):
            self.assertEqual(sorted(c[node_id].members), ["n1", "n2", "n3", "n4"], node_id)
            self.assertEqual(c[node_id].quorum(), 3)
            self.assertEqual(c.commands(node_id), [f"op{i}" for i in range(5)], node_id)
        self.assertEqual(c["n1"].config_index, 7)

        # three of four are needed from now on
        c.crash("n3")
        c.crash("n4")
        await c.propose("n1", "stuck")
        self.assertNotIn("stuck", c.commands("n1"))
        c.boot("n4", bootstrap={})
        await c.advance(0.3)
        self.assertIn("stuck", c.commands("n1"))

    async def test_joining_node_never_stands_for_election(self):
        c = Cluster()
        await c.elect("n1")
        c.add_node("n4")
        await c.advance(30)
        self.assertEqual([m for src, _, m in c.sent if src == "n4" and m["type"] == REQUEST_VOTE], [])
        self.assertEqual(c["n4"].current_term, 0)

    async def test_new_member_can_vote_and_be_elected(self):
        c = Cluster()
        await c.elect("n1")
        c.add_node("n4")
        c["n1"].propose_membership(with_node(c, "n1", "n4"))
        await c.advance(0.3)
        c.crash("n1")
        await c.elect("n4")
        self.assertEqual(c.leaders(), ["n4"])
        await c.propose("n4", "from-n4")
        self.assertEqual(c.commands("n2"), ["from-n4"])

    async def test_membership_is_read_from_the_log_after_a_restart(self):
        c = Cluster()
        await c.elect("n1")
        c.add_node("n4")
        c["n1"].propose_membership(with_node(c, "n1", "n4"))
        await c.advance(0.3)
        c.crash("n2")
        c.boot("n2")        # the config file still lists three nodes
        self.assertEqual(sorted(c["n2"].members), ["n1", "n2", "n3", "n4"])
        self.assertEqual(c["n2"].config_index, 2)


class Rules(unittest.IsolatedAsyncioTestCase):
    async def test_only_the_leader(self):
        c = Cluster()
        await c.elect("n1")
        self.assertEqual(c["n2"].propose_membership(without_node(c, "n1", "n3")), (False, "not the leader"))

    async def test_one_node_at_a_time(self):
        c = Cluster()
        await c.elect("n1")
        two_more = dict(with_node(c, "n1", "n4"), n5=c.info("n5"))
        self.assertEqual(c["n1"].propose_membership(two_more),
                         (False, "only one node can be added or removed at a time"))
        swap = dict(without_node(c, "n1", "n3"), n4=c.info("n4"))
        self.assertFalse(c["n1"].propose_membership(swap)[0])
        self.assertEqual(sorted(c["n1"].members), ["n1", "n2", "n3"])

    async def test_next_change_waits_for_the_previous_one_to_commit(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n2")
        c.crash("n3")
        c.add_node("n4")
        c.crash("n4")
        self.assertTrue(c["n1"].propose_membership(with_node(c, "n1", "n4"))[0])
        accepted, message = c["n1"].propose_membership(without_node(c, "n1", "n4"))
        self.assertEqual((accepted, message), (False, "another membership change is still in progress"))

    async def test_new_leader_commits_in_its_own_term_first(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n1")
        c.drop = lambda src, dst, m: m["type"] == APPEND_ENTRIES_REPLY
        leader = await c.elect("n2")
        self.assertEqual(leader.commit_index, 1, "its no-op is not committed yet")
        accepted, message = leader.propose_membership(without_node(c, "n2", "n1"))
        self.assertFalse(accepted)
        self.assertIn("has not committed", message)

        c.drop = None
        await c.advance(0.2)
        self.assertTrue(leader.propose_membership(without_node(c, "n2", "n1"))[0])

    async def test_uncommitted_change_is_undone_with_the_entry(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n1")
        self.assertTrue(c["n1"].propose_membership(with_node(c, "n1", "n4"))[0])
        self.assertEqual(sorted(c["n1"].members), ["n1", "n2", "n3", "n4"], "used as soon as it is in the log")

        await c.elect("n2")
        c.heal()
        await c.advance(0.3)
        self.assertEqual(sorted(c["n1"].members), ["n1", "n2", "n3"])
        self.assertEqual(c["n1"].config_index, 0)
        self.assertNotIn(ENTRY_CONFIG, [kind for _, kind in c.log_of("n1")])


class RemovingNodes(unittest.IsolatedAsyncioTestCase):
    async def test_removed_node_learns_about_it_and_goes_quiet(self):
        c = Cluster()
        await c.elect("n1")
        accepted, _ = c["n1"].propose_membership(without_node(c, "n1", "n3"))
        self.assertTrue(accepted)
        await c.advance(0.3)
        self.assertEqual(sorted(c["n1"].members), ["n1", "n2"])
        self.assertEqual(sorted(c["n3"].members), ["n1", "n2"], "n3 has the entry that removed it")
        self.assertEqual(c["n1"]._leaving, {})

        c.sent.clear()
        await c.advance(60)
        self.assertEqual([m for _, dst, m in c.sent if dst == "n3" and m["type"] == APPEND_ENTRIES], [],
                         "no heartbeats for a node that left")
        self.assertEqual([m for src, _, m in c.sent if src == "n3"], [], "and it does not ask for votes")
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})

    async def test_cluster_works_without_the_removed_node(self):
        c = Cluster()
        await c.elect("n1")
        c["n1"].propose_membership(without_node(c, "n1", "n3"))
        await c.advance(0.3)
        self.assertEqual(c["n1"].quorum(), 2)
        await c.propose("n1", "op1")
        self.assertEqual(c.commands("n2"), ["op1"])
        self.assertEqual(c.commands("n3"), [], "it gets nothing new")

    async def test_node_that_was_down_is_told_when_it_comes_back(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        c["n1"].propose_membership(without_node(c, "n1", "n3"))
        await c.advance(5)
        self.assertEqual(c["n1"]._leaving, {"n3": 2})
        c.boot("n3")
        await c.advance(0.3)
        self.assertEqual(sorted(c["n3"].members), ["n1", "n2"])
        self.assertEqual(c["n1"]._leaving, {})

    async def test_removed_node_that_never_heard_cannot_disturb(self):
        c = Cluster(ids=("n1", "n2", "n3", "n4"))
        await c.elect("n1")
        c.isolate("n4")
        c["n1"].propose_membership(without_node(c, "n1", "n4"))
        await c.advance(0.3)
        c.crash("n1")           # the only node that knew n4 still had to be told
        await c.elect("n2")
        term = c["n2"].current_term

        c.heal()
        await c.advance(60)
        self.assertEqual(sorted(c["n4"].members), ["n1", "n2", "n3", "n4"], "n4 still thinks it is a member")
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c["n2"].current_term, term)
        self.assertEqual(c["n3"].current_term, term)

    async def test_node_can_come_back_with_an_empty_disk(self):
        c = Cluster()
        await c.elect("n1")
        for i in range(5):
            await c.propose("n1", f"op{i}")
        c["n1"].propose_membership(without_node(c, "n1", "n3"))
        await c.advance(0.3)
        self.assertEqual(c["n1"].match_index["n3"], 7)

        c.crash("n3")
        c.add_node("n3")
        self.assertTrue(c["n1"].propose_membership(with_node(c, "n1", "n3"))[0])
        self.assertEqual(c["n1"].match_index["n3"], 0, "what it had before does not count any more")
        await c.advance(0.3)
        self.assertEqual(c.commands("n3"), [f"op{i}" for i in range(5)])
        self.assertEqual(sorted(c["n3"].members), ["n1", "n2", "n3"])
        self.assertEqual(c["n3"].role, FOLLOWER)
        self.assertEqual(c["n1"].role, LEADER)


if __name__ == "__main__":
    unittest.main()
