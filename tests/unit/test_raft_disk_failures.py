import unittest

from synboard.raft import FOLLOWER, LEADER
from synboard.raft.messages import REQUEST_VOTE

from .raft_sim import Cluster


class FullDisk(unittest.IsolatedAsyncioTestCase):
    """A node whose disk is full must stay out of the way, not spin through terms."""

    async def test_no_election_without_a_saved_vote(self):
        c = Cluster()
        for storage in c.storages.values():
            storage.fail_meta = True
        await c.advance(120)
        self.assertEqual(c.leaders(), [])
        self.assertEqual(c.terms(), {"n1": 0, "n2": 0, "n3": 0}, "terms must not run away")
        self.assertEqual([c[n].elections_started for n in c.nodes], [0, 0, 0])
        self.assertIn("No space left", c["n1"].storage_error)
        self.assertIn("No space left", c["n1"].status()["storage_error"])

        # disks are cleaned up: the cluster forms by itself
        for storage in c.storages.values():
            storage.fail_meta = False
        await c.advance(3)
        self.assertEqual(len(c.leaders()), 1)
        self.assertIsNone(c[c.leaders()[0]].storage_error)

    async def test_healthy_node_takes_over(self):
        c = Cluster()
        c.storages["n1"].fail_meta = True       # n1 would normally go first
        await c.advance(2)
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c["n1"].role, FOLLOWER)
        self.assertEqual(c["n1"].leader_id, "n2")
        self.assertEqual(c["n1"].elections_started, 0)

    async def test_broken_node_cannot_be_the_deciding_vote(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n1")
        c.storages["n2"].fail_meta = True
        await c.advance(20)
        self.assertEqual(c.leaders(), [], "n3 alone is not a majority")
        self.assertLessEqual(c["n3"].current_term - 1, 12, "each attempt needs a pre-vote round first")

    async def test_no_vote_without_saving_it(self):
        c = Cluster()
        c.storages["n3"].fail_meta = True
        request = {"type": REQUEST_VOTE, "term": 1, "candidate_id": "n1", "src": "n1",
                   "last_log_index": 0, "last_log_term": 0}
        c["n3"].handle_message(request)
        self.assertFalse(c.queue[-1][2]["vote_granted"])
        self.assertIsNone(c["n3"].voted_for)
        self.assertEqual(c["n3"].current_term, 1, "the term itself is taken over")
        self.assertEqual(c.storages["n3"].term, 0)

        c.storages["n3"].fail_meta = False
        c["n3"].handle_message(request)
        self.assertTrue(c.queue[-1][2]["vote_granted"])
        self.assertEqual((c.storages["n3"].term, c.storages["n3"].voted_for), (1, "n1"))

    async def test_follower_does_not_acknowledge_what_it_could_not_store(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        c.storages["n2"].fail_log = True
        await c.propose("n1", "op1")
        await c.advance(1)
        self.assertEqual(c["n2"].log.last_index, 1)
        self.assertEqual(c["n1"].match_index["n2"], 1)
        self.assertEqual(c.commands("n1"), [], "one copy is not a majority")
        self.assertIsNotNone(c["n2"].storage_error)

        c.storages["n2"].fail_log = False
        await c.advance(0.3)
        self.assertEqual(c.commands("n1"), ["op1"])
        self.assertEqual(c.commands("n2"), ["op1"])
        self.assertIsNone(c["n2"].storage_error)

    async def test_leader_that_cannot_write_steps_down(self):
        c = Cluster()
        await c.elect("n1")
        c.storages["n1"].fail_log = True
        self.assertIsNone(await c.propose("n1", "op1"))
        self.assertEqual(c["n1"].role, FOLLOWER)
        self.assertEqual(c["n1"].log.last_index, 1, "nothing half-written stays in memory")

        await c.advance(3)
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c["n2"].current_term, 2, "the broken node must not keep winning elections")
        await c.propose("n2", "op2")
        self.assertEqual(c.commands("n2"), ["op2"])
        self.assertEqual(c.commands("n3"), ["op2"])

    async def test_new_leader_that_cannot_write_its_first_entry_gives_up(self):
        c = Cluster()
        c.storages["n1"].fail_log = True
        await c.advance(1.1)
        self.assertEqual(c["n1"].role, FOLLOWER)
        await c.advance(3)
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c["n2"].current_term, 2)

    async def test_conflicting_entries_stay_when_they_cannot_be_removed(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n1")
        await c.propose("n1", "lost")
        await c.elect("n2")
        c.storages["n1"].fail_log = True
        c.heal()
        await c.advance(0.5)
        self.assertEqual(c["n1"].log.last_index, 2, "memory and disk still agree")
        self.assertEqual(len(c.storages["n1"].entries), 2)

        c.storages["n1"].fail_log = False
        await c.advance(0.5)
        self.assertEqual(c.storages["n1"].entries, c.storages["n2"].entries)
        self.assertEqual(c["n2"].role, LEADER)


if __name__ == "__main__":
    unittest.main()
