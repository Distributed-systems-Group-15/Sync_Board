"""A real SynBoard cluster inside the test process.

Nodes are complete SynBoardNode objects with their own ports and data
directories on 127.0.0.1; only the timeouts are shortened. Clients talk to
them over real WebSockets, the same way a browser does.
"""

import asyncio
import json
import shutil
import tempfile
import time
import unittest
import urllib.error
import urllib.request
import uuid

from synboard.api.websocket import connect
from synboard.config import NodeConfig, Timing
from synboard.node import SynBoardNode

from ..support import free_port

FAST = dict(heartbeat=0.03, election_timeout=(0.2, 0.4), presence_interval=0.1, presence_ttl=0.5,
            op_retry=0.1, op_timeout=30.0, join_retry=0.1, keepalive_interval=10.0, keepalive_timeout=30.0)


def rect(**fields):
    obj = {"id": uuid.uuid4().hex[:16], "type": "rect", "x": 10, "y": 20, "w": 40, "h": 30,
           "color": "#4f46e5", "width": 2, "fill": False}
    obj.update(fields)
    return obj


class Browser:
    """A WebSocket client that behaves like the whiteboard page."""

    def __init__(self, ws, name):
        self.ws = ws
        self.name = name
        self.inbox = []
        self.welcome = None

    async def send(self, message):
        await self.ws.send(json.dumps(message))

    async def expect(self, kind, where=None, timeout=10):
        """The next message of a type; everything else is kept for later."""
        for position, message in enumerate(self.inbox):
            if message.get("t") == kind and (where is None or where(message)):
                return self.inbox.pop(position)
        deadline = time.monotonic() + timeout
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise AssertionError(f"{self.name}: no '{kind}' message within {timeout}s")
            try:
                message = json.loads(await asyncio.wait_for(self.ws.recv(), left))
            except asyncio.TimeoutError:
                continue
            if message.get("t") == kind and (where is None or where(message)):
                return message
            self.inbox.append(message)

    async def op(self, op, wait="ack", timeout=10):
        op = dict(op)
        op.setdefault("op_id", uuid.uuid4().hex[:20])
        await self.send({"t": "op", "op": op})
        if wait is None:
            return op
        return await self.expect(wait, lambda m: m.get("op_id") == op["op_id"], timeout)

    async def add(self, obj=None, **kw):
        obj = obj or rect()
        await self.op({"kind": "add", "object": obj}, **kw)
        return obj

    async def close(self):
        await self.ws.close()


class ClusterTest(unittest.IsolatedAsyncioTestCase):
    SIZE = 3
    TIMING = {}

    async def asyncSetUp(self):
        self.dir = tempfile.mkdtemp(prefix="synboard-it-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.infos = {f"n{i}": self.new_info() for i in range(1, self.SIZE + 1)}
        self.nodes = {}
        self.browsers = []
        for node_id in self.infos:
            await self.start(node_id)
        await self.leader()

    async def asyncTearDown(self):
        for browser in self.browsers:
            browser.ws.abort()
        for node_id in list(self.nodes):
            await self.stop(node_id)

    def new_info(self):
        return {"host": "127.0.0.1", "peer_port": free_port(), "http_port": free_port()}

    async def start(self, node_id, info=None, join=(), known=None):
        """Starts a node. Without `info` it is one of the initial members."""
        initial = info is None
        config = NodeConfig(
            node_id=node_id, info=dict(info or self.infos[node_id]),
            bootstrap_members=self.infos if initial else {},
            known_nodes=self.infos if known is None else known,
            data_dir=f"{self.dir}/{node_id}", bind_host="127.0.0.1",
            join=[("127.0.0.1", self.infos[peer]["peer_port"]) for peer in join],
            timing=Timing(**dict(FAST, **self.TIMING)))
        node = SynBoardNode(config)
        await node.start()
        self.nodes[node_id] = node
        return node

    async def stop(self, node_id):
        await self.nodes.pop(node_id).stop()

    async def wait(self, check, timeout=10, what="condition"):
        deadline = time.monotonic() + timeout
        while True:
            value = check()
            if value:
                return value
            if time.monotonic() > deadline:
                raise AssertionError(f"timed out waiting for {what}")
            await asyncio.sleep(0.01)

    def current_leader(self, among=None):
        nodes = [self.nodes[n] for n in (among or self.nodes) if n in self.nodes]
        leaders = [n.node_id for n in nodes if n.raft.is_leader()]
        if len(leaders) == 1 and all(n.raft.leader_id == leaders[0] for n in nodes):
            return leaders[0]
        return None

    async def leader(self, among=None, timeout=10):
        return await self.wait(lambda: self.current_leader(among), timeout, "a leader everyone agrees on")

    def followers(self):
        leader = self.current_leader()
        return [node_id for node_id in self.nodes if node_id != leader]

    async def converged(self, among=None, timeout=10):
        """Waits until the nodes have applied the same log and returns the common digest."""
        def same():
            nodes = [self.nodes[n] for n in (among or self.nodes)]
            states = {(n.raft.last_applied, n.board.digest) for n in nodes}
            caught_up = all(n.raft.last_applied == n.raft.commit_index == n.raft.log.last_index for n in nodes)
            return states.pop()[1] if len(states) == 1 and caught_up else None
        return await self.wait(same, timeout, "all replicas to converge")

    async def browser(self, node_id, board="main", name=None, user=None, color="#123456"):
        ws = await connect("127.0.0.1", self.nodes[node_id].config.info["http_port"])
        browser = Browser(ws, name or f"user-{len(self.browsers) + 1}")
        self.browsers.append(browser)
        await browser.send({"t": "hello", "board": board, "user": user or browser.name,
                            "name": browser.name, "color": color})
        browser.welcome = await browser.expect("welcome")
        return browser

    def url(self, node_id):
        return f"http://127.0.0.1:{self.nodes[node_id].config.info['http_port']}"

    async def http(self, node_id, path, method="GET"):
        """(status, parsed JSON or raw bytes) of a request to a node."""
        def fetch():
            request = urllib.request.Request(self.url(node_id) + path, method=method)
            try:
                with urllib.request.urlopen(request, timeout=5) as response:
                    return response.status, response.headers.get("Content-Type", ""), response.read()
            except urllib.error.HTTPError as error:
                with error:
                    return error.code, error.headers.get("Content-Type", ""), error.read()
        status, content_type, body = await asyncio.get_running_loop().run_in_executor(None, fetch)
        return status, json.loads(body) if "json" in content_type else body

    def objects(self, node_id, board="main"):
        return self.nodes[node_id].board.snapshot(board)
