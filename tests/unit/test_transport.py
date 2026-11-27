import asyncio
import json
import unittest
from unittest import mock

from synboard import transport as transport_module
from synboard.transport import PeerTransport

from ..support import eventually, free_port


class TransportTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # the real timeouts are sized for a network, not for a test
        patcher = mock.patch.multiple(transport_module, CONNECT_TIMEOUT=0.5, SEND_TIMEOUT=0.3,
                                      RECONNECT_DELAY=0.05)
        patcher.start()
        self.addCleanup(patcher.stop)

    async def node(self, node_id, port=None, start=True):
        port = port or free_port()
        inbox = []
        transport = PeerTransport(node_id, "127.0.0.1", port, ("127.0.0.1", port), inbox.append)
        transport.inbox = inbox
        if start:
            await transport.start()
        self.addAsyncCleanup(transport.stop)
        return transport

    async def pair(self):
        a, b = await self.node("a"), await self.node("b")
        a.set_members({"b": {"host": "127.0.0.1", "peer_port": b.peer_port}})
        b.set_members({"a": {"host": "127.0.0.1", "peer_port": a.peer_port}})
        return a, b


class Delivery(TransportTest):
    async def test_messages_arrive_in_order_with_the_sender_stamped(self):
        a, b = await self.pair()
        for i in range(200):
            a.send("b", {"type": "Test", "n": i})
        await eventually(lambda: len(b.inbox) == 200)
        self.assertEqual([m["n"] for m in b.inbox], list(range(200)))
        self.assertEqual(b.inbox[0]["src"], "a")
        self.assertEqual(b.inbox[0]["src_addr"], ["127.0.0.1", a.peer_port])
        self.assertEqual((a.messages_sent, b.messages_received), (200, 200))

    async def test_both_directions(self):
        a, b = await self.pair()
        a.send("b", {"type": "Ping"})
        await eventually(lambda: b.inbox)
        b.send("a", {"type": "Pong"})
        await eventually(lambda: a.inbox)
        self.assertEqual(a.inbox[0]["type"], "Pong")
        self.assertTrue(a.connected["b"] and b.connected["a"])
        self.assertTrue(a.heard_within("b", 5))
        self.assertFalse(a.heard_within("nobody", 5))

    async def test_large_message(self):
        a, b = await self.pair()
        a.send("b", {"type": "Big", "blob": "x" * 3_000_000})
        await eventually(lambda: b.inbox)
        self.assertEqual(len(b.inbox[0]["blob"]), 3_000_000)

    async def test_unknown_peer_and_self_are_ignored(self):
        a, _ = await self.pair()
        a.send("stranger", {"type": "Test"})
        a.send("a", {"type": "Test"})
        await asyncio.sleep(0.05)
        self.assertEqual(a.messages_sent, 0)
        self.assertEqual(a.inbox, [])

    async def test_message_to_a_bare_address(self):
        a, b = await self.node("a"), await self.node("b")
        a.send_to_address(("127.0.0.1", b.peer_port), {"type": "JoinRequest", "node_id": "a"})
        await eventually(lambda: b.inbox)
        self.assertEqual(b.inbox[0]["node_id"], "a")
        # b had never heard of a and can answer now
        self.assertEqual(b.addresses["a"], ("127.0.0.1", a.peer_port))
        b.send("a", {"type": "Welcome"})
        await eventually(lambda: a.inbox)

    async def test_bare_address_nobody_listens_on(self):
        a = await self.node("a")
        a.send_to_address(("127.0.0.1", free_port()), {"type": "JoinRequest"})
        await eventually(lambda: not a._one_shots)


class Addresses(TransportTest):
    async def test_configured_address_is_not_overridden_by_the_peer(self):
        a, b = await self.pair()
        b.advertise_addr = ("10.9.9.9", 1234)       # b announces an address nobody can reach
        b.send("a", {"type": "Test"})
        await eventually(lambda: a.inbox)
        self.assertEqual(a.addresses["b"], ("127.0.0.1", b.peer_port))

    async def test_follows_an_address_change_in_the_configuration(self):
        a, old = await self.pair()
        a.send("b", {"type": "Test", "to": "old"})
        await eventually(lambda: old.inbox)

        new = await self.node("b")
        a.set_members({"b": {"host": "127.0.0.1", "peer_port": new.peer_port}})
        a.send("b", {"type": "Test", "to": "new"})
        await eventually(lambda: new.inbox)
        self.assertEqual(new.inbox[0]["to"], "new")
        self.assertEqual(len(old.inbox), 1)

    async def test_peer_status(self):
        a, b = await self.pair()
        self.assertEqual(a.peer_status(), {"b": {"address": f"127.0.0.1:{b.peer_port}",
                                                 "connected": False, "last_heard_s": None}})
        a.send("b", {"type": "Ping"})
        b.send("a", {"type": "Pong"})
        await eventually(lambda: a.inbox and b.inbox)
        status = a.peer_status()["b"]
        self.assertTrue(status["connected"])
        self.assertLess(status["last_heard_s"], 2)


class Failures(TransportTest):
    async def test_peer_that_is_down(self):
        a = await self.node("a")
        port = free_port()
        a.set_members({"b": {"host": "127.0.0.1", "peer_port": port}})
        for i in range(50):
            a.send("b", {"type": "Test", "n": i})
        await eventually(lambda: a.connected.get("b") is False)
        await eventually(lambda: a._queues["b"].empty(), what="queued messages to be dropped")

        # it comes up later: new messages get through, the old ones are gone
        b = await self.node("b", port=port)
        async def keep_sending():
            a.send("b", {"type": "Test", "n": "late"})
            return b.inbox
        for _ in range(200):
            if await keep_sending():
                break
            await asyncio.sleep(0.02)
        self.assertEqual(b.inbox[0]["n"], "late")
        self.assertTrue(a.connected["b"])

    async def test_reconnects_after_the_peer_restarts(self):
        a, b = await self.pair()
        a.send("b", {"type": "Test", "n": 1})
        await eventually(lambda: b.inbox)
        port = b.peer_port
        await b.stop()

        b2 = await self.node("b", port=port)
        for _ in range(300):
            a.send("b", {"type": "Test", "n": 2})
            if b2.inbox:
                break
            await asyncio.sleep(0.02)
        self.assertTrue(b2.inbox, "nothing arrived after the restart")

    async def test_peer_that_stops_reading(self):
        done = asyncio.Event()

        async def never_read(reader, writer):
            await done.wait()
            writer.transport.abort()

        port = free_port()
        black_hole = await asyncio.start_server(never_read, "127.0.0.1", port)
        self.addCleanup(black_hole.close)
        self.addCleanup(done.set)
        a = await self.node("a")
        a.set_members({"b": {"host": "127.0.0.1", "peer_port": port}})
        payload = "x" * 100_000
        for _ in range(300):
            a.send("b", {"type": "Test", "blob": payload})
        await eventually(lambda: a.connected.get("b") is True)
        await eventually(lambda: a.connected.get("b") is False, what="the send timeout")
        self.assertTrue(a._queues["b"].empty())
        done.set()
        await asyncio.sleep(0.05)

    async def test_garbage_on_the_wire_is_skipped(self):
        b = await self.node("b")
        _, writer = await asyncio.open_connection("127.0.0.1", b.peer_port)
        writer.write(b"not json at all\n[1, 2, 3]\n\"text\"\n")
        writer.write(json.dumps({"type": "Test", "src": "x", "src_addr": "nonsense"}).encode() + b"\n")
        writer.write(json.dumps({"type": "Test", "src": "x", "src_addr": ["h", 1]}).encode() + b"\n")
        await writer.drain()
        await eventually(lambda: len(b.inbox) == 2)
        self.assertEqual(b.addresses, {"x": ("h", 1)})
        writer.close()

    async def test_failing_handler_does_not_break_the_connection(self):
        a, b = await self.pair()
        seen = []

        def handler(message):
            seen.append(message["n"])
            if message["n"] == 1:
                raise RuntimeError("boom")

        b.on_message = handler
        for n in (1, 2, 3):
            a.send("b", {"type": "Test", "n": n})
        await eventually(lambda: seen == [1, 2, 3])

    async def test_oversized_message_closes_only_that_connection(self):
        with mock.patch.object(transport_module, "STREAM_LIMIT", 64 * 1024):
            a, b = await self.pair()
        a.send("b", {"type": "Big", "blob": "x" * 300_000})
        for _ in range(300):
            a.send("b", {"type": "Small"})
            if b.inbox:
                break
            await asyncio.sleep(0.02)
        self.assertEqual(b.inbox[0]["type"], "Small")

    async def test_full_queue_drops_instead_of_blocking(self):
        a = await self.node("a")
        with mock.patch.object(transport_module, "SEND_QUEUE_SIZE", 10):
            a.set_members({"b": {"host": "127.0.0.1", "peer_port": free_port()}})
            for i in range(500):
                a.send("b", {"type": "Test", "n": i})
        self.assertLessEqual(a._queues["b"].qsize(), 10)

    async def test_stop_releases_everything(self):
        a, b = await self.pair()
        a.send("b", {"type": "Ping"})
        b.send("a", {"type": "Pong"})
        await eventually(lambda: a.inbox and b.inbox)
        await a.stop()
        await b.stop()
        self.assertTrue(all(task.done() for t in (a, b) for task in t._tasks.values()))
        self.assertEqual((a._readers, b._readers), ({}, {}))
        a.send("b", {"type": "TooLate"})       # must not start anything again
        self.assertTrue(all(task.done() for task in a._tasks.values()))
        # the port is free again
        again = await self.node("a", port=a.peer_port)
        self.assertIsNotNone(again._server)


if __name__ == "__main__":
    unittest.main()
