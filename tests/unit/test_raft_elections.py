import unittest

from synboard.raft import CANDIDATE, FOLLOWER, LEADER
from synboard.raft.messages import APPEND_ENTRIES, REQUEST_VOTE, REQUEST_VOTE_REPLY

from .raft_sim import Cluster


def vote_requests(cluster, real_only=False):
    return [(src, dst, m) for src, dst, m in cluster.sent
            if m["type"] == REQUEST_VOTE and not (real_only and m.get("pre_vote"))]


class Elections(unittest.IsolatedAsyncioTestCase):
    async def test_single_node_elects_itself(self):
        c = Cluster(ids=("n1",))
        await c.advance(1.1)
        self.assertEqual(c["n1"].role, LEADER)
        self.assertEqual(c["n1"].current_term, 1)
        self.assertEqual(c["n1"].commit_index, 1, "its no-op entry commits right away")

    async def test_first_node_to_time_out_becomes_leader(self):
        c = Cluster()
        await c.advance(1.2)
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})
        for node_id in ("n2", "n3"):
            self.assertEqual(c[node_id].role, FOLLOWER)
            self.assertEqual(c[node_id].leader_id, "n1")
            self.assertEqual(c[node_id].voted_for, "n1")
        # the no-op of the new term is committed everywhere
        await c.advance(0.3)
        self.assertEqual([c[n].commit_index for n in c.nodes], [1, 1, 1])
        self.assertEqual(c.log_of("n3"), [(1, "noop")])

    async def test_heartbeats_keep_followers_quiet(self):
        c = Cluster()
        await c.elect("n1")
        await c.advance(10)
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})
        self.assertEqual(c["n1"].elections_started, 1)

    async def test_new_leader_after_crash(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n1")
        await c.advance(1.3)
        self.assertEqual(c.leaders(), [], "followers wait for their election timeout")
        await c.advance(0.3)
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c["n2"].current_term, 2)
        self.assertEqual(c["n3"].leader_id, "n2")

    async def test_no_leader_without_a_majority(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n1")
        c.crash("n2")
        await c.advance(30)
        self.assertEqual(c.leaders(), [])
        self.assertEqual(c["n3"].role, FOLLOWER)
        self.assertEqual(c["n3"].current_term, 1, "asking for pre-votes must not cost a term")

    async def test_one_vote_per_term(self):
        c = Cluster()
        request = {"type": REQUEST_VOTE, "term": 1, "last_log_index": 0, "last_log_term": 0}
        c["n3"].handle_message(dict(request, candidate_id="n1", src="n1"))
        c["n3"].handle_message(dict(request, candidate_id="n2", src="n2"))
        replies = {dst: m["vote_granted"] for _, dst, m in c.queue}
        self.assertEqual(replies, {"n1": True, "n2": False})
        self.assertEqual(c.storages["n3"].voted_for, "n1", "the vote is on disk before the reply leaves")

        # same answer after a restart
        c.queue.clear()
        c.boot("n3")
        c["n3"].handle_message(dict(request, candidate_id="n2", src="n2"))
        self.assertFalse(c.queue[-1][2]["vote_granted"])

    async def test_stale_log_cannot_win(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n3")
        await c.propose("n1", "op1")
        c.crash("n1")
        c.heal()
        # n3 times out first but misses op1, so n2 refuses and wins later
        c["n3"]._election_deadline = c.clock.now
        await c.advance(2.5)
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c.commands("n3"), ["op1"])

    async def test_split_vote_is_retried(self):
        c = Cluster(ids=("n1", "n2", "n3", "n4"))
        # two candidates in the same term take two votes each
        for candidate, voter in (("n1", "n3"), ("n2", "n4")):
            c[candidate]._start_election()
            c[voter].handle_message(dict(c[candidate]._vote_request(1), src=candidate))
        c.queue.clear()
        self.assertEqual([c[n].role for n in ("n1", "n2")], [CANDIDATE, CANDIDATE])
        await c.advance(6)
        self.assertEqual(len(c.leaders()), 1)


class PreVote(unittest.IsolatedAsyncioTestCase):
    async def test_cut_off_node_does_not_disturb_the_cluster(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n3")
        await c.advance(60)
        self.assertEqual(c["n3"].current_term, 1, "it kept asking but never raised its term")
        self.assertEqual(c["n3"].elections_started, 0)

        c.heal()
        await c.advance(5)
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})
        self.assertEqual(c["n3"].leader_id, "n1")

    async def test_pre_vote_refused_while_the_leader_is_alive(self):
        c = Cluster()
        await c.elect("n1")
        # n3 loses the leader only, n2 still hears it
        c.cut.update({("n1", "n3"), ("n3", "n1")})
        await c.advance(20)
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})
        self.assertEqual({src for src, _, _ in vote_requests(c, real_only=True)}, {"n1"})
        self.assertTrue(any(src == "n3" for src, _, _ in vote_requests(c)), "n3 did ask")

    async def test_node_that_only_sends_cannot_raise_terms(self):
        # what a firewall blocking incoming connections looks like
        c = Cluster()
        await c.elect("n1")
        c.cut.update({("n1", "n3"), ("n2", "n3")})
        await c.advance(60)
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})
        self.assertEqual(c.leaders(), ["n1"])

    async def test_refused_pre_vote_tells_a_node_the_current_term(self):
        c = Cluster()
        c["n3"]._start_pre_vote()
        c["n3"].handle_message({"type": REQUEST_VOTE_REPLY, "pre_vote": True, "vote_granted": False,
                                "term": 7, "src": "n1"})
        self.assertEqual(c["n3"].current_term, 7)
        self.assertEqual(c["n3"].role, FOLLOWER)
        self.assertEqual(c["n3"].elections_started, 0)

    async def test_pre_vote_answer_for_an_older_round_is_ignored(self):
        c = Cluster()
        c["n3"]._become_follower(4)
        c["n3"]._start_pre_vote()
        for voter in ("n1", "n2"):
            c["n3"].handle_message({"type": REQUEST_VOTE_REPLY, "pre_vote": True, "vote_granted": True,
                                    "term": 3, "src": voter})
        self.assertEqual((c["n3"].role, c["n3"].current_term), (FOLLOWER, 4))

    async def test_failed_election_goes_back_to_asking(self):
        c = Cluster()
        c.isolate("n1")
        c["n1"]._start_election()
        self.assertEqual((c["n1"].role, c["n1"].current_term), (CANDIDATE, 1))
        await c.advance(30)
        self.assertEqual(c["n1"].current_term, 1)
        self.assertEqual(c["n1"].role, FOLLOWER)


class LeaderStickiness(unittest.IsolatedAsyncioTestCase):
    async def test_vote_request_ignored_while_leader_is_alive(self):
        c = Cluster()
        await c.elect("n1")
        outsider = {"type": REQUEST_VOTE, "term": 99, "candidate_id": "n9", "src": "n9",
                    "last_log_index": 50, "last_log_term": 50}
        for node_id in ("n1", "n2", "n3"):
            c[node_id].handle_message(outsider)
        self.assertEqual(c.terms(), {"n1": 1, "n2": 1, "n3": 1})
        self.assertEqual(c.leaders(), ["n1"])

    async def test_vote_request_accepted_once_the_leader_is_gone(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n1")
        c.clock.now += 1.01     # just past the minimum election timeout
        c["n2"].handle_message(dict(c["n3"]._vote_request(2), src="n3"))
        self.assertEqual(c["n2"].current_term, 2)
        self.assertEqual(c["n2"].voted_for, "n3")


class CheckQuorum(unittest.IsolatedAsyncioTestCase):
    async def test_leader_without_majority_steps_down(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n1")
        await c.advance(2.8)
        self.assertEqual(c["n1"].role, LEADER, "short hiccups are tolerated")
        await c.advance(0.4)
        self.assertEqual(c["n1"].role, FOLLOWER)
        self.assertIsNone(c["n1"].leader_id)
        self.assertEqual(c["n1"].current_term, 1)

        # the other two carried on without it, and it rejoins as a follower
        self.assertEqual(c.leaders(), ["n2"])
        c.heal()
        await c.advance(1)
        self.assertEqual(c["n1"].leader_id, "n2")
        self.assertEqual(c.leaders(), ["n2"])

    async def test_leader_that_can_send_but_not_receive_steps_down(self):
        c = Cluster()
        await c.elect("n1")
        c.cut.update({("n2", "n1"), ("n3", "n1")})
        await c.advance(8)
        self.assertNotIn("n1", c.leaders())
        self.assertEqual(len(c.leaders()), 1)

    async def test_one_slow_follower_is_fine(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        await c.advance(20)
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c["n1"].current_term, 1)


class HigherTerms(unittest.IsolatedAsyncioTestCase):
    async def test_old_leader_steps_down_when_it_sees_a_newer_term(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n1")
        await c.advance(0.5)
        c["n2"]._last_leader_contact = c["n3"]._last_leader_contact = 0.0
        c["n2"]._election_deadline = c.clock.now
        await c.advance(0.2)
        self.assertEqual(c["n2"].role, LEADER)
        self.assertEqual(c["n1"].role, LEADER, "n1 has not noticed yet")

        c.heal()
        await c.advance(0.3)
        self.assertEqual(c.leaders(), ["n2"])
        self.assertEqual(c["n1"].current_term, 2)
        self.assertEqual(c["n1"].leader_id, "n2")

    async def test_heartbeat_from_an_old_term_is_rejected(self):
        c = Cluster()
        await c.elect("n1")
        c["n2"]._become_follower(5)
        c["n2"].handle_message({"type": APPEND_ENTRIES, "term": 1, "leader_id": "n1", "src": "n1",
                                "prev_log_index": 0, "prev_log_term": 0, "entries": [], "leader_commit": 0})
        reply = c.queue[-1][2]
        self.assertFalse(reply["success"])
        self.assertEqual(reply["term"], 5)


if __name__ == "__main__":
    unittest.main()
