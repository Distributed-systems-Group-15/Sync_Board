import asyncio

from synboard.api.websocket import connect

from .harness import ClusterTest


class HttpApi(ClusterTest):
    async def test_status(self):
        leader = await self.leader()
        a = await self.browser(leader)
        await a.add()
        await self.converged()
        status, body = await self.http(leader, "/api/status")
        self.assertEqual(status, 200)
        expected = {"node", "url", "uptime_s", "role", "term", "leader", "voted_for", "commit_index",
                    "last_applied", "log_length", "members", "quorum", "elections_started", "replication",
                    "storage_error", "member", "digest", "boards", "clients", "pending_ops", "alive_peers",
                    "peers", "metrics"}
        self.assertEqual(set(body), expected)
        self.assertEqual((body["role"], body["leader"], body["members"], body["quorum"]),
                         ("leader", leader, ["n1", "n2", "n3"], 2))
        self.assertEqual((body["boards"], body["clients"], body["pending_ops"]), ({"main": 1}, 1, 0))
        self.assertEqual(body["url"], self.url(leader))
        self.assertEqual(sorted(body["replication"]), sorted(self.followers()))
        self.assertEqual(body["metrics"]["applied_ops_total"], 1)
        self.assertEqual(body["digest"], self.nodes[leader].board.digest[:12])

        follower = (await self.http(self.followers()[0], "/api/status"))[1]
        self.assertEqual((follower["role"], follower["replication"], follower["digest"]),
                         ("follower", None, body["digest"]))

    async def test_cluster_and_board(self):
        a = await self.browser("n2", board="plans")
        obj = await a.add()
        await self.converged()
        status, cluster = await self.http("n3", "/api/cluster")
        self.assertEqual(status, 200)
        self.assertEqual(cluster["nodes"], [{"id": n, "url": self.url(n)} for n in ("n1", "n2", "n3")])
        self.assertEqual((cluster["leader"], cluster["node"]), (await self.leader(), "n3"))

        board = (await self.http("n3", "/api/board?board=plans"))[1]
        self.assertEqual((board["node"], board["board"], board["objects"]), ("n3", "plans", [obj]))
        self.assertEqual(board["index"], self.nodes["n3"].raft.last_applied)
        self.assertEqual((await self.http("n3", "/api/board"))[1]["objects"], [], "the default board is main")

    async def test_web_app_is_served(self):
        for path in ("/", "/dashboard", "/static/style.css"):
            status, body = await self.http("n1", path)
            self.assertEqual(status, 200, path)
            self.assertGreater(len(body), 50)
        self.assertEqual((await self.http("n1", "/static/../synboard/node.py"))[0], 404)
        self.assertEqual((await self.http("n1", "/nope"))[0], 404)


class Presence(ClusterTest):
    async def test_users_on_other_nodes_show_up(self):
        alice = await self.browser("n1", name="alice", color="#e11d48")
        bob = await self.browser("n2", name="bob")
        elsewhere = await self.browser("n3", board="other", name="eve")

        users = (await alice.expect("presence", lambda m: len(m["users"]) == 2))["users"]
        self.assertEqual(sorted((u["name"], u["node"]) for u in users), [("alice", "n1"), ("bob", "n2")])
        self.assertEqual(next(u for u in users if u["name"] == "alice")["color"], "#e11d48")

        await bob.close()
        await alice.expect("presence", lambda m: [u["name"] for u in m["users"]] == ["alice"])
        self.assertTrue(elsewhere.welcome)

    async def test_cursors_are_relayed_to_the_same_board_only(self):
        alice = await self.browser("n1", name="alice")
        bob = await self.browser("n2", name="bob")
        same_node = await self.browser("n1", name="dan")
        other_board = await self.browser("n2", board="other", name="eve")

        await alice.send({"t": "cursor", "x": 12.5, "y": 7})
        for browser in (bob, same_node):
            cursor = await browser.expect("cursor")
            self.assertEqual((cursor["user"], cursor["name"], cursor["node"], cursor["x"], cursor["y"]),
                             ("alice", "alice", "n1", 12.5, 7))
        await bob.send({"t": "cursor", "x": 1, "y": 2})
        await alice.expect("cursor", lambda m: m["user"] == "bob")
        await asyncio.sleep(0.2)
        self.assertFalse([m for m in other_board.inbox if m["t"] == "cursor"])
        self.assertFalse([m for m in alice.inbox if m["t"] == "cursor" and m["user"] == "alice"], "no echo")

    async def test_status_is_pushed_to_browsers(self):
        leader = await self.leader()
        a = await self.browser(self.followers()[0])
        status = await a.expect("status", lambda m: len(m["alive_peers"]) == 2)
        self.assertEqual((status["role"], status["leader"], status["members"], status["member"]),
                         ("follower", leader, ["n1", "n2", "n3"], True))

    async def test_dead_node_disappears_from_alive_peers(self):
        victim = self.followers()[0]
        watcher = [n for n in self.nodes if n != victim][0]
        await self.wait(lambda: victim in self.nodes[watcher].presence.alive_peers())
        await self.stop(victim)
        await self.wait(lambda: victim not in self.nodes[watcher].presence.alive_peers(),
                        what="the failure detector")


class SilentBrowsers(ClusterTest):
    TIMING = {"keepalive_interval": 0.2, "keepalive_timeout": 0.6}

    async def test_browser_that_stops_answering_is_dropped(self):
        polite = await self.browser("n1", name="polite")
        ghost = await connect("127.0.0.1", self.nodes["n1"].config.info["http_port"])
        await ghost.send('{"t": "hello", "board": "main", "user": "ghost", "name": "ghost", "color": "#000000"}')
        self.addCleanup(ghost.abort)
        await self.wait(lambda: len(self.nodes["n1"].sessions) == 2)

        # the ghost never reads again, so it never answers a ping
        await polite.expect("presence", lambda m: [u["name"] for u in m["users"]] == ["polite"], timeout=5)
        self.assertEqual(len(self.nodes["n1"].sessions), 1)
