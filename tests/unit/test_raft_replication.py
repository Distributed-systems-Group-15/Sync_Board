import asyncio
import unittest

from synboard.raft import ENTRY_COMMAND, FOLLOWER, LEADER
from synboard.raft import node as raft_node
from synboard.raft.messages import APPEND_ENTRIES, APPEND_ENTRIES_REPLY

from .raft_sim import Cluster


def append_messages(cluster, dst=None):
    return [m for _, to, m in cluster.sent if m["type"] == APPEND_ENTRIES and (dst is None or to == dst)]


class Replication(unittest.IsolatedAsyncioTestCase):
    async def test_command_reaches_every_node_in_order(self):
        c = Cluster()
        await c.elect("n1")
        for i in range(1, 6):
            self.assertEqual(await c.propose("n1", f"op{i}"), i + 1)    # index 1 is the no-op
        await c.advance(0.2)
        for node_id in c.nodes:
            self.assertEqual(c.commands(node_id), ["op1", "op2", "op3", "op4", "op5"], node_id)
            self.assertEqual([index for index, _ in c.applied[node_id]], [1, 2, 3, 4, 5, 6])
            self.assertEqual(c[node_id].commit_index, 6)
        self.assertEqual(c.storages["n3"].entries, c.storages["n1"].entries)

    async def test_only_the_leader_takes_proposals(self):
        c = Cluster()
        await c.elect("n1")
        self.assertIsNone(c["n2"].propose_command({"op_id": "x", "kind": "clear"}))
        self.assertEqual(c["n2"].log.last_index, 1)

    async def test_nothing_commits_without_a_majority(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n2")
        c.crash("n3")
        await c.propose("n1", "op1")
        self.assertEqual(c["n1"].log.last_index, 2)
        self.assertEqual(c["n1"].commit_index, 1)
        self.assertEqual(c.commands("n1"), [])

        c.boot("n2")
        await c.advance(0.2)
        self.assertEqual(c["n1"].commit_index, 2)
        self.assertEqual(c.commands("n1"), ["op1"])
        self.assertEqual(c.commands("n2"), ["op1"])

    async def test_one_failed_follower_does_not_block_commits(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        await c.propose("n1", "op1")
        self.assertEqual(c.commands("n1"), ["op1"])
        # the leader announces the commit right away, not with the next heartbeat
        self.assertEqual(c.commands("n2"), ["op1"])
        self.assertEqual(c.commands("n3"), [])

    async def test_retried_operation_is_appended_once(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n2")
        c.crash("n3")
        self.assertEqual(await c.propose("n1", "op1"), 2)
        self.assertIsNone(await c.propose("n1", "op1"), "still waiting in the log")
        c.boot("n2")
        await c.advance(0.2)
        self.assertIsNone(await c.propose("n1", "op1"), "already applied")
        self.assertEqual(c["n1"].log.last_index, 2)

    async def test_restarted_follower_catches_up(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        for i in range(150):
            await c.propose("n1", f"op{i}")
        c.boot("n3")
        self.assertEqual(c["n3"].commit_index, 0, "the commit index is not stored on disk")
        await c.advance(0.5)
        self.assertEqual(c["n3"].log.last_index, 151)
        self.assertEqual(c.commands("n3"), c.commands("n1"))
        self.assertEqual(len(c.commands("n3")), 150)

    async def test_follower_with_an_empty_disk_gets_the_whole_log(self):
        c = Cluster()
        await c.elect("n1")
        for i in range(10):
            await c.propose("n1", f"op{i}")
        c.crash("n3")
        c.storages["n3"].__init__()
        c.boot("n3")
        await c.advance(0.5)
        self.assertEqual(c.commands("n3"), c.commands("n1"))

    async def test_batches_are_limited_by_entry_count(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        for i in range(200):
            await c.propose("n1", f"op{i}")
        c.sent.clear()
        c.boot("n3")
        await c.advance(0.5)
        sizes = [len(m["entries"]) for m in append_messages(c, "n3")]
        self.assertEqual(max(sizes), c["n1"].max_batch)
        self.assertEqual(c["n3"].log.last_index, 201)

    async def test_batches_are_limited_by_size(self):
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        big = "x" * 400_000
        for i in range(6):
            await c.propose("n1", f"op{i}", payload=big)
        c.sent.clear()
        c.boot("n3")
        await c.advance(0.5)
        sizes = [len(m["entries"]) for m in append_messages(c, "n3") if m["entries"]]
        self.assertLessEqual(max(sizes), 2, "about 1 MB per message")
        self.assertEqual(c.commands("n3"), [f"op{i}" for i in range(6)])

    async def test_one_huge_entry_still_goes_out(self):
        c = Cluster()
        await c.elect("n1")
        await c.propose("n1", "big", payload="x" * (3 * raft_node.MAX_BATCH_BYTES))
        self.assertEqual(c.commands("n2"), [] if c["n2"].commit_index < 2 else ["big"])
        await c.advance(0.2)
        self.assertEqual(c.commands("n2"), ["big"])

    async def test_long_backlog_is_applied_in_pieces(self):
        c = Cluster()
        await c.elect("n1")
        chunk = raft_node.APPLY_CHUNK
        for i in range(chunk * 3):
            await c.propose("n1", f"op{i}")
        c.crash("n3")
        c.boot("n3")

        # one heartbeat tells the restarted node that everything is committed
        c["n1"]._broadcast_append_entries()
        heartbeat = next(m for _, dst, m in c.queue if dst == "n3")
        c.queue.clear()
        c["n3"].handle_message(heartbeat)
        self.assertEqual(len(c.applied["n3"]), chunk, "the rest waits for the next loop pass")
        await asyncio.sleep(0)
        self.assertEqual(len(c.applied["n3"]), 2 * chunk)
        await c.settle()
        self.assertEqual([index for index, _ in c.applied["n3"]], list(range(1, chunk * 3 + 2)))


class LogRepair(unittest.IsolatedAsyncioTestCase):
    async def test_uncommitted_entries_of_a_deposed_leader_are_replaced(self):
        c = Cluster()
        await c.elect("n1")
        await c.propose("n1", "committed")

        # n1 keeps accepting writes it can no longer replicate
        c.isolate("n1")
        await c.propose("n1", "lost1")
        await c.propose("n1", "lost2")
        self.assertEqual(c["n1"].log.last_index, 4)

        await c.elect("n2")
        await c.propose("n2", "kept")
        c.heal()
        await c.advance(0.5)

        self.assertEqual(c.leaders(), ["n2"])
        for node_id in c.nodes:
            self.assertEqual(c.commands(node_id), ["committed", "kept"], node_id)
        self.assertEqual(c.storages["n1"].entries, c.storages["n2"].entries)

    async def test_committed_entries_survive_a_leader_change(self):
        c = Cluster()
        await c.elect("n1")
        await c.propose("n1", "op1")
        c.crash("n1")
        await c.elect("n3")
        await c.propose("n3", "op2")
        self.assertEqual(c.commands("n2"), ["op1", "op2"])
        self.assertEqual(c.commands("n3"), ["op1", "op2"])
        self.assertEqual(c.log_of("n3"), [(1, "noop"), (1, "command"), (2, "noop"), (2, "command")])

    async def test_entries_of_older_terms_need_a_newer_entry_to_commit(self):
        # figure 8 of the Raft paper
        c = Cluster()
        await c.elect("n1")
        c.crash("n3")
        c.cut.add(("n2", "n1"))                  # n2 stores the entry but n1 never hears the ack
        await c.propose("n1", "old")
        self.assertEqual(c["n2"].log.last_index, 2)
        self.assertEqual(c["n1"].commit_index, 1)

        # n2 takes over in term 2. Keep n3's answers away so we can feed them in one by one.
        c.heal()
        c.crash("n1")
        c.boot("n3")
        c.drop = lambda src, dst, m: m["type"] == APPEND_ENTRIES_REPLY
        leader = await c.elect("n2")
        self.assertEqual(c.log_of("n2"), [(1, "noop"), (1, "command"), (2, "noop")])

        def ack(match_index):
            leader.handle_message({"type": APPEND_ENTRIES_REPLY, "term": 2, "src": "n3", "success": True,
                                   "match_index": match_index, "conflict_index": 0})

        ack(2)      # "old" is on a majority now, but it is from term 1
        self.assertEqual(leader.commit_index, 1)
        ack(3)      # the no-op of term 2 is on a majority: both commit
        self.assertEqual(leader.commit_index, 3)
        self.assertEqual(c.commands("n2"), ["old"])

    async def test_follower_refuses_to_replace_a_committed_entry(self):
        c = Cluster()
        await c.elect("n1")
        await c.propose("n1", "op1")
        await c.advance(0.2)
        bogus = {"type": APPEND_ENTRIES, "term": 1, "leader_id": "n1", "src": "n1",
                 "prev_log_index": 1, "prev_log_term": 1, "leader_commit": 2,
                 "entries": [{"term": 9, "type": ENTRY_COMMAND, "data": {"op_id": "evil"}}]}
        c["n2"].handle_message(bogus)
        self.assertEqual(c.commands("n2"), ["op1"])
        self.assertEqual(c["n2"].log.term_at(2), 1)

    async def test_conflict_hint_skips_a_whole_term(self):
        c = Cluster()
        await c.elect("n1")
        c.isolate("n1")
        for i in range(30):
            await c.propose("n1", f"lost{i}")
        await c.elect("n2")
        c.heal()
        c.sent.clear()
        await c.advance(0.3)
        self.assertEqual(c.storages["n1"].entries, c.storages["n2"].entries)
        rejected = [m for _, to, m in c.sent if to == "n2" and m.get("success") is False]
        self.assertLessEqual(len(rejected), 3, "not one round trip per entry")


class Restart(unittest.IsolatedAsyncioTestCase):
    async def test_whole_cluster_restart_keeps_the_log(self):
        c = Cluster()
        await c.elect("n1")
        for i in range(5):
            await c.propose("n1", f"op{i}")
        await c.advance(0.2)
        for node_id in list(c.nodes):
            c.crash(node_id)
        for node_id in list(c.nodes):
            c.boot(node_id)
            self.assertEqual(c.commands(node_id), [], "nothing is applied before a leader confirms it")
            self.assertEqual(c[node_id].current_term, 1)

        await c.advance(1.5)
        self.assertEqual(c.leaders(), ["n1"])
        self.assertEqual(c["n1"].current_term, 2)
        for node_id in c.nodes:
            self.assertEqual(c.commands(node_id), [f"op{i}" for i in range(5)], node_id)

    async def test_single_node_applies_its_log_after_a_restart(self):
        c = Cluster(ids=("n1",))
        await c.advance(1.1)
        await c.propose("n1", "op1")
        c.crash("n1")
        c.boot("n1")
        await c.advance(1.1)
        self.assertEqual(c["n1"].role, LEADER)
        self.assertEqual(c.commands("n1"), ["op1"])

    async def test_status(self):
        c = Cluster()
        await c.elect("n1")
        await c.propose("n1", "op1")
        await c.advance(0.2)
        status = c["n1"].status()
        self.assertEqual(status["role"], LEADER)
        self.assertEqual(status["replication"], {"n2": {"match": 2, "next": 3}, "n3": {"match": 2, "next": 3}})
        self.assertEqual((status["commit_index"], status["last_applied"], status["log_length"]), (2, 2, 2))
        self.assertEqual((status["members"], status["quorum"]), (["n1", "n2", "n3"], 2))
        self.assertIsNone(status["storage_error"])
        follower = c["n2"].status()
        self.assertEqual((follower["role"], follower["leader"], follower["replication"]), (FOLLOWER, "n1", None))


if __name__ == "__main__":
    unittest.main()
