import asyncio
import json
import time
import unittest
from unittest import mock

from synboard.api import ws_session
from synboard.api.websocket import WebSocketClosed
from synboard.api.ws_session import ClientSession

from ..support import eventually


class FakeSocket:
    """Stands in for a WebSocket: records what is sent, can block or fail."""

    def __init__(self):
        self.sent, self.pings, self.aborted = [], 0, False
        self.blocked = asyncio.Event()
        self.blocked.set()
        self.fail_with = None
        self.last_seen = time.monotonic() - 60

    async def send(self, text):
        await self.blocked.wait()
        if self.fail_with:
            raise self.fail_with
        self.sent.append(text)

    async def ping(self):
        self.pings += 1

    def abort(self):
        self.aborted = True


class SessionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.socket = FakeSocket()
        self.session = ClientSession(self.socket, "s1")
        self.addCleanup(self.session.close)

    async def test_messages_are_sent_in_order(self):
        for i in range(20):
            self.session.send({"t": "applied", "index": i})
        await eventually(lambda: len(self.socket.sent) == 20)
        self.assertEqual([json.loads(text)["index"] for text in self.socket.sent], list(range(20)))

    async def test_preencoded_text_goes_out_as_is(self):
        self.session.send_text('{"t":"presence"}')
        await eventually(lambda: self.socket.sent)
        self.assertEqual(self.socket.sent, ['{"t":"presence"}'])

    async def test_sending_never_blocks_the_caller(self):
        self.socket.blocked.clear()         # a browser that reads nothing
        for i in range(100):
            self.session.send({"n": i})     # returns at once
        self.assertEqual(self.socket.sent, [])
        self.socket.blocked.set()
        await eventually(lambda: len(self.socket.sent) == 100)

    async def test_browser_that_falls_too_far_behind_is_dropped(self):
        self.socket.blocked.clear()
        with mock.patch.object(ws_session, "MAX_QUEUED_MESSAGES", 10):
            for i in range(50):
                self.session.send({"n": i})
        self.assertTrue(self.session.closed)
        self.assertTrue(self.socket.aborted)
        self.session.send({"n": "after"})   # silently ignored from here on

    async def test_ping(self):
        self.session.ping()
        self.session.send({"t": "x"})
        await eventually(lambda: self.socket.sent)
        self.assertEqual(self.socket.pings, 1)

    async def test_write_error_closes_the_session(self):
        for error in (WebSocketClosed("gone"), OSError(64, "Host is down")):
            socket = FakeSocket()
            socket.fail_with = error
            session = ClientSession(socket, "s2")
            session.send({"t": "x"})
            await eventually(lambda: session.closed)
            self.assertTrue(socket.aborted)

    async def test_close_twice(self):
        self.session.close()
        self.session.close()
        self.assertTrue(self.socket.aborted)
        await asyncio.sleep(0)
        self.assertTrue(self.session._writer.done())

    async def test_describe_and_idle_time(self):
        self.session.user_id, self.session.name, self.session.color = "u1", "Ada", "#16a34a"
        self.assertEqual(self.session.describe(), {"user": "u1", "name": "Ada", "color": "#16a34a"})
        self.assertGreater(self.session.idle_for(), 59)


if __name__ == "__main__":
    unittest.main()
