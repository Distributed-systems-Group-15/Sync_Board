import asyncio

from .harness import ClusterTest


class Joining(ClusterTest):
    async def test_fourth_node_joins_a_running_cluster(self):
        a = await self.browser("n1")
        objs = [await a.add() for _ in range(5)]

        n4 = await self.start("n4", info=self.new_info(), join=["n2"])    # n2 passes it on to the leader
        await self.wait(lambda: all(sorted(n.raft.members) == ["n1", "n2", "n3", "n4"] for n in self.nodes.values()),
                        what="n4 to be a member everywhere")
        await self.converged()
        self.assertEqual(self.objects("n4"), objs)
        self.assertEqual(n4.raft.quorum(), 3)
        self.assertTrue(n4.membership.admitted)

        # it serves browsers like any other node
        b = await self.browser("n4")
        self.assertEqual(b.welcome["objects"], objs)
        new = await b.add()
        await self.converged()
        self.assertIn(new, self.objects("n1"))

    async def test_new_member_counts_for_the_majority(self):
        await self.start("n4", info=self.new_info(), join=["n1", "n2", "n3"])
        await self.wait(lambda: len(self.nodes[self.current_leader() or "n1"].raft.members) == 4)
        await self.converged()
        # two of four down: no majority any more
        leader = await self.leader()
        others = [n for n in self.nodes if n != leader]
        await self.stop(others[0])
        await self.stop(others[1])
        a = await self.browser(leader)
        op = await a.op({"kind": "clear"}, wait=None)
        with self.assertRaises(AssertionError):
            await a.expect("ack", lambda m: m["op_id"] == op["op_id"], timeout=0.6)


class Removing(ClusterTest):
    async def test_removed_node_steps_aside(self):
        leader = await self.leader()
        victim = self.followers()[0]
        watcher = await self.browser(victim)
        term = self.nodes[leader].raft.current_term

        status, answer = await self.http(leader, f"/api/cluster/remove?node={victim}", "POST")
        self.assertEqual((status, answer["ok"]), (200, True))

        remaining = sorted(n for n in self.infos if n != victim)
        await self.wait(lambda: sorted(self.nodes[victim].raft.members) == remaining,
                        what="the removed node to learn about it")
        # its browsers are told to go elsewhere
        cluster = (await watcher.expect("cluster", lambda m: len(m["cluster"]["nodes"]) == 2))["cluster"]
        self.assertEqual([n["id"] for n in cluster["nodes"]], remaining)
        status = (await self.http(victim, "/api/status"))[1]
        self.assertFalse(status["member"])

        # and it leaves the others alone
        await asyncio.sleep(1.5)
        self.assertEqual(await self.leader(among=remaining), leader)
        self.assertEqual(self.nodes[leader].raft.current_term, term)
        self.assertEqual(self.nodes[victim].raft.current_term, term)

        a = await self.browser(leader)
        obj = await a.add()
        await self.converged(among=remaining)
        self.assertEqual(self.objects(remaining[1]), [obj])
        self.assertEqual(self.objects(victim), [], "nothing new reaches the removed node")

    async def test_remove_right_after_joining_sticks(self):
        await self.start("n4", info=self.new_info(), join=["n1"])
        leader = await self.leader(among=["n1", "n2", "n3"])
        await self.wait(lambda: "n4" in self.nodes[leader].raft.members and
                        self.nodes[leader].raft.config_index <= self.nodes[leader].raft.commit_index)
        status, _ = await self.http(leader, "/api/cluster/remove?node=n4", "POST")
        self.assertEqual(status, 200)
        await asyncio.sleep(1.0)        # several join retries
        self.assertEqual(sorted(self.nodes[leader].raft.members), ["n1", "n2", "n3"])

    async def test_removed_node_can_be_started_again_with_join(self):
        leader = await self.leader()
        victim = self.followers()[0]
        info = self.infos[victim]
        await self.stop(victim)
        await self.http(leader, f"/api/cluster/remove?node={victim}", "POST")
        await self.wait(lambda: victim not in self.nodes[leader].raft.members)
        a = await self.browser(leader)
        obj = await a.add()

        # it comes back with its old disk, still believing it is a member
        seeds = [n for n in self.infos if n != victim]
        await self.start(victim, info=info, join=seeds)
        await self.wait(lambda: victim in self.nodes[leader].raft.members, what="the node to be re-added")
        await self.converged()
        self.assertEqual(self.objects(victim), [obj])
        self.assertEqual(await self.leader(), leader)

    async def test_refusals(self):
        leader = await self.leader()
        follower = self.followers()[0]
        self.assertEqual(await self.http(leader, "/api/cluster/remove?node=n9"),
                         (405, {"error": "use POST"}))
        self.assertEqual(await self.http(leader, "/api/cluster/remove?node=n9", "POST"),
                         (409, {"error": "n9 is not a member"}))
        self.assertEqual(await self.http(leader, f"/api/cluster/remove?node={leader}", "POST"),
                         (409, {"error": "the leader cannot remove itself"}))
        status, answer = await self.http(follower, "/api/cluster/remove?node=n1", "POST")
        self.assertEqual((status, answer["error"], answer["leader"]), (409, "not the leader", leader))
        self.assertEqual(answer["leader_url"], self.url(leader))


class AddressChange(ClusterTest):
    async def test_cluster_file_wins_over_addresses_in_the_log(self):
        # put a membership entry with the current addresses into the log
        leader = await self.leader()
        await self.start("n4", info=self.new_info(), join=["n1"])
        await self.wait(lambda: len(self.nodes[leader].raft.members) == 4)
        await self.converged()
        for node_id in list(self.nodes):
            await self.stop(node_id)

        # the three original machines come back with new ports, the file is updated
        self.infos = {node_id: self.new_info() for node_id in self.infos}
        for node_id in self.infos:
            await self.start(node_id)
        new_leader = await self.leader()
        members = self.nodes[new_leader].raft.members
        self.assertEqual(sorted(members), ["n1", "n2", "n3", "n4"])
        self.assertEqual(members["n2"], self.infos["n2"])
