import json

from .harness import ClusterTest, rect


class Drawing(ClusterTest):
    async def test_op_through_a_follower_reaches_every_node_and_browser(self):
        leader = await self.leader()
        f1, f2 = self.followers()
        alice = await self.browser(f1, name="alice")
        bob = await self.browser(f2, name="bob")
        carol = await self.browser(leader, name="carol")

        obj = rect()
        ack = await alice.op({"kind": "add", "object": obj})
        self.assertGreaterEqual(ack["index"], 2)
        self.assertIsInstance(ack["latency_ms"], float)

        for browser in (alice, bob, carol):
            applied = await browser.expect("applied")
            self.assertEqual(applied["index"], ack["index"])
            self.assertEqual(applied["op"]["object"], obj)
            self.assertEqual((applied["op"]["board"], applied["op"]["user"]), ("main", "alice"))

        await self.converged()
        for node_id in self.nodes:
            self.assertEqual(self.objects(node_id), [obj], node_id)

    async def test_all_operation_kinds(self):
        a = await self.browser(self.followers()[0])
        first, second, third = rect(), rect(), rect()
        await a.add(first)
        await a.add(second)
        await a.op({"kind": "update", "object": dict(first, x=500)})
        await a.op({"kind": "delete", "ids": [second["id"]]})
        await a.op({"kind": "batch", "ops": [{"kind": "add", "object": third},
                                             {"kind": "delete", "ids": [first["id"]]}]})
        await self.converged()
        for node_id in self.nodes:
            self.assertEqual(self.objects(node_id), [third])
        await a.op({"kind": "clear"})
        await self.converged()
        self.assertEqual(self.objects(self.followers()[1]), [])

    async def test_update_cannot_bring_back_a_deleted_object(self):
        a = await self.browser("n1")
        b = await self.browser("n2")
        obj = await a.add()
        await b.op({"kind": "delete", "ids": [obj["id"]]})
        await a.op({"kind": "update", "object": dict(obj, x=1)})
        await self.converged()
        self.assertEqual(self.objects("n3"), [])

    async def test_concurrent_writers_end_up_identical(self):
        browsers = [await self.browser(node_id, name=f"w{i}") for i, node_id in enumerate(self.nodes)]

        async def draw(browser):
            return [await browser.add() for _ in range(25)]

        import asyncio
        drawn = await asyncio.gather(*(draw(b) for b in browsers))
        await self.converged()
        boards = [json.dumps(self.objects(node_id), sort_keys=True) for node_id in self.nodes]
        self.assertEqual(len(set(boards)), 1)
        self.assertEqual(len(self.objects("n1")), 75)
        self.assertEqual({o["id"] for o in self.objects("n1")}, {o["id"] for objs in drawn for o in objs})

    async def test_boards_do_not_mix(self):
        main = await self.browser("n1", board="main")
        other = await self.browser("n1", board="other")
        obj = await main.add()
        mine = await other.add()
        await self.converged()
        self.assertEqual(self.objects("n2", "main"), [obj])
        self.assertEqual(self.objects("n2", "other"), [mine])
        self.assertFalse(any(m["t"] == "applied" and m["op"]["board"] == "main" for m in other.inbox))

    async def test_newcomer_gets_a_snapshot(self):
        a = await self.browser("n1")
        objs = [await a.add() for _ in range(3)]
        await self.converged()
        late = await self.browser("n3")
        self.assertEqual(late.welcome["objects"], objs)
        self.assertEqual(late.welcome["index"], self.nodes["n3"].raft.last_applied)
        self.assertEqual(late.welcome["node"], "n3")
        self.assertEqual([n["id"] for n in late.welcome["cluster"]["nodes"]], ["n1", "n2", "n3"])
        # and everything after the snapshot arrives as events
        new = await a.add()
        self.assertEqual((await late.expect("applied"))["op"]["object"], new)


class ExactlyOnce(ClusterTest):
    async def test_resent_operation_is_applied_once(self):
        a = await self.browser("n1")
        obj = rect()
        op = {"kind": "add", "object": obj, "op_id": "fixed-id-1"}
        await a.op(op)
        again = await a.op(op)
        self.assertEqual((again["index"], again["latency_ms"]), (None, None))

        # the same id through another node, as after a failover
        b = await self.browser("n2")
        self.assertEqual((await b.op(op))["t"], "ack")
        await self.converged()
        self.assertEqual(self.objects("n3"), [obj])
        self.assertEqual(self.nodes["n3"].board.applied_ops, 1)


class BadInput(ClusterTest):
    async def test_rejected_operations(self):
        a = await self.browser("n1")
        cases = {"unknown operation kind": {"kind": "explode"},
                 "object with string id required": {"kind": "add"},
                 "unknown object type": {"kind": "add", "object": {"id": "x", "type": "blob"}},
                 "stroke points": {"kind": "add", "object": {"id": "s", "type": "stroke", "points": []}},
                 "nested batches": {"kind": "batch", "ops": [{"kind": "batch", "ops": []}]},
                 "delete needs a list of ids": {"kind": "delete", "ids": "abc"}}
        for reason, op in cases.items():
            self.assertIn(reason, (await a.op(op, wait="nack"))["reason"])
        await a.send({"t": "op", "op": {"kind": "clear"}})
        self.assertEqual((await a.expect("nack"))["reason"], "missing op_id")
        self.assertEqual(self.nodes["n1"].raft.log.last_index, 1, "nothing but the no-op reached the log")

    async def test_nan_never_reaches_the_log(self):
        a = await self.browser("n1")
        await a.ws.send('{"t": "op", "op": {"op_id": "nan-1", "kind": "add", "object": '
                        '{"id": "r", "type": "rect", "x": NaN, "y": 0, "w": 1, "h": Infinity}}}')
        self.assertIn("needs a number", (await a.expect("nack"))["reason"])

    async def test_garbage_does_not_end_the_session(self):
        a = await self.browser("n1")
        for junk in ("not json", "[1, 2]", '"text"', "5", '{"t": "mystery"}', '{"t": "cursor", "x": "a"}'):
            await a.ws.send(junk)
        await a.send({"t": "ping", "ts": 42})
        self.assertEqual(await a.expect("pong"), {"t": "pong", "ts": 42})
        self.assertEqual((await a.op({"kind": "add", "object": rect()}))["t"], "ack")

    async def test_nothing_is_accepted_before_hello(self):
        from synboard.api.websocket import connect
        ws = await connect("127.0.0.1", self.nodes["n1"].config.info["http_port"])
        await ws.send(json.dumps({"t": "op", "op": {"op_id": "early", "kind": "clear"}}))
        await ws.send(json.dumps({"t": "hello", "board": "main", "user": "u", "name": "n", "color": "#000000"}))
        self.assertEqual(json.loads(await ws.recv())["t"], "welcome")
        self.assertEqual(self.nodes["n1"].operations.pending, {})
        ws.abort()

    async def test_hello_fields_are_cleaned_up(self):
        a = await self.browser("n1", board="b" * 200, name="x" * 200, color="javascript:alert(1)")
        session = next(iter(self.nodes["n1"].sessions))
        self.assertEqual((len(session.board), len(session.name), session.color), (64, 40, "#888888"))
        self.assertEqual(a.welcome["board"], "b" * 64)
