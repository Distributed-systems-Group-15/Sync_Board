import asyncio
import json

from .harness import ClusterTest, rect


class LeaderFailure(ClusterTest):
    async def test_new_leader_and_no_lost_writes(self):
        old = await self.leader()
        survivor = self.followers()[0]
        a = await self.browser(survivor)
        before = [await a.add() for _ in range(5)]
        term = self.nodes[old].raft.current_term

        await self.stop(old)
        new = await self.leader()
        self.assertNotEqual(new, old)
        self.assertGreater(self.nodes[new].raft.current_term, term)

        after = [await a.add() for _ in range(5)]
        await self.converged()
        for node_id in self.nodes:
            self.assertEqual(self.objects(node_id), before + after)

    async def test_write_sent_during_the_election_still_commits(self):
        old = await self.leader()
        a = await self.browser(self.followers()[0])
        await self.stop(old)
        obj = rect()
        ack = await a.op({"kind": "add", "object": obj})     # no leader at this moment
        self.assertEqual(ack["t"], "ack")
        await self.converged()
        self.assertEqual(self.objects(self.followers()[0]), [obj])

    async def test_restarted_node_catches_up_from_disk_and_leader(self):
        victim = self.followers()[0]
        a = await self.browser(await self.leader())
        early = [await a.add() for _ in range(10)]
        await self.converged()

        await self.stop(victim)
        late = [await a.add() for _ in range(10)]
        node = await self.start(victim)
        self.assertEqual(node.raft.log.last_index, 11, "its own log came back from disk")
        self.assertEqual(node.board.applied_ops, 0, "but nothing is applied before a leader confirms it")

        digest = await self.converged()
        self.assertEqual(self.objects(victim), early + late)
        self.assertEqual(node.board.digest, digest)

    async def test_whole_cluster_restart_keeps_the_board(self):
        a = await self.browser("n1")
        objs = [await a.add() for _ in range(8)]
        digest = await self.converged()
        for node_id in list(self.nodes):
            await self.stop(node_id)
        for node_id in self.infos:
            await self.start(node_id)
        await self.leader()
        self.assertEqual(await self.converged(), digest)
        self.assertEqual(self.objects("n2"), objs)
        self.assertEqual((await self.browser("n3")).welcome["objects"], objs)


class NoMajority(ClusterTest):
    async def test_write_waits_and_commits_when_a_node_returns(self):
        f1, f2 = self.followers()
        leader = await self.leader()
        a = await self.browser(f1)
        await self.stop(leader)
        await self.stop(f2)

        op = await a.op({"kind": "add", "object": rect()}, wait=None)
        with self.assertRaises(AssertionError):
            await a.expect("ack", lambda m: m["op_id"] == op["op_id"], timeout=0.5)
        self.assertEqual(self.objects(f1), [], "one node of three must not commit anything")

        await self.start(f2)
        ack = await a.expect("ack", lambda m: m["op_id"] == op["op_id"])
        self.assertEqual(ack["t"], "ack")


class GivingUp(ClusterTest):
    TIMING = {"op_timeout": 1.0}

    async def test_browser_is_told_when_the_wait_is_over(self):
        f1, f2 = self.followers()
        a = await self.browser(f1)
        await self.stop(await self.leader())
        await self.stop(f2)
        nack = await a.op({"kind": "add", "object": rect()}, wait="nack")
        self.assertEqual(nack["reason"], "timed out: no majority available")
        self.assertEqual(self.nodes[f1].operations.pending, {})

    async def test_lonely_node_does_not_run_up_its_term(self):
        f1, f2 = self.followers()
        await self.stop(await self.leader())
        await self.stop(f2)
        term = self.nodes[f1].raft.current_term
        await asyncio.sleep(2.0)        # several election timeouts
        self.assertEqual(self.nodes[f1].raft.current_term, term)
        self.assertIsNone(self.nodes[f1].raft.leader_id)


class DiskTrouble(ClusterTest):
    async def test_node_with_a_full_disk_is_reported_and_recovers(self):
        victim = self.followers()[0]
        node = self.nodes[victim]
        a = await self.browser(await self.leader())
        real_append = node.storage.append

        def full(entries):
            raise OSError(28, "No space left on device")

        node.storage.append = full
        objs = [await a.add() for _ in range(3)]       # the other two are still a majority
        status = (await self.http(victim, "/api/status"))[1]
        self.assertIn("No space left", status["storage_error"])
        self.assertEqual(status["log_length"], 1)

        node.storage.append = real_append
        await self.converged()
        self.assertEqual(self.objects(victim), objs)
        self.assertIsNone((await self.http(victim, "/api/status"))[1]["storage_error"])
