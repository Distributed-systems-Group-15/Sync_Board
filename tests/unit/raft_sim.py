"""A small in-memory cluster for testing RaftNode without sockets or real time.

Messages go through a queue that the test drains, links can be cut, and the
clock only moves when the test says so.
"""

import asyncio
import copy
import errno
import json
from collections import deque

from synboard.raft import ENTRY_COMMAND, LEADER, RaftNode


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class MemoryStorage:
    """RaftStorage without the disk. Set fail_meta / fail_log to simulate a full disk."""

    def __init__(self):
        self.term, self.voted_for, self.entries = 0, None, []
        self.fail_meta = self.fail_log = False

    def load(self):
        return self.term, self.voted_for, copy.deepcopy(self.entries)

    def save_meta(self, term, voted_for):
        if self.fail_meta:
            raise OSError(errno.ENOSPC, "No space left on device")
        self.term, self.voted_for = term, voted_for

    def append(self, entries):
        if self.fail_log:
            raise OSError(errno.ENOSPC, "No space left on device")
        self.entries.extend(copy.deepcopy(entries))

    def truncate(self, keep):
        if self.fail_log:
            raise OSError(errno.ENOSPC, "No space left on device")
        del self.entries[keep:]

    def entry_size(self, position):
        return len(json.dumps(self.entries[position]))

    def close(self):
        pass


class FakeTransport:
    def __init__(self, network, node_id):
        self.network, self.node_id = network, node_id

    def set_members(self, members):
        pass

    def send(self, peer, message):
        # the json round trip is what the real transport does to a message
        self.network.queue.append((self.node_id, peer, json.loads(json.dumps(dict(message, src=self.node_id)))))


class Cluster:
    def __init__(self, ids=("n1", "n2", "n3"), members=None):
        self.clock = FakeClock()
        self.queue = deque()
        self.cut = set()            # (src, dst) pairs that drop messages
        self.drop = None            # optional drop(src, dst, message) -> bool for finer control
        self.down = set()
        self.nodes, self.storages, self.applied = {}, {}, {}
        self.sent = []              # (src, dst, message) for everything delivered
        members = members if members is not None else ids
        self.bootstrap = {n: {"host": "sim", "peer_port": 1, "http_port": 2} for n in members}
        self.delays = {}
        for position, node_id in enumerate(ids):
            self.storages[node_id] = MemoryStorage()
            # n1 times out after 1.0s, n2 after 1.4s, ...: tests know who moves first
            self.delays[node_id] = min(3.0, 1.0 + 0.4 * position)
            self.boot(node_id)

    def boot(self, node_id, bootstrap=None):
        """(Re)starts a node from whatever its storage holds."""
        self.applied[node_id] = []
        seen = set()

        def on_apply(index, entry, log=self.applied[node_id]):
            log.append((index, entry))
            if entry["type"] == ENTRY_COMMAND:
                seen.add(entry["data"].get("op_id"))

        self.down.discard(node_id)
        node = RaftNode(
            node_id, FakeTransport(self, node_id), self.storages[node_id],
            self.bootstrap if bootstrap is None else bootstrap,
            on_apply=on_apply, on_membership_change=lambda members: None,
            is_duplicate=seen.__contains__,
            heartbeat_interval=0.1, election_timeout=(1.0, 3.0), clock=self.clock)

        def fixed_timer(delay=self.delays.setdefault(node_id, 3.0)):
            node._election_deadline = self.clock.now + delay

        node._reset_election_timer = fixed_timer    # instead of the random one
        fixed_timer()
        self.nodes[node_id] = node
        return node

    def add_node(self, node_id):
        """A fresh node that is not in anybody's configuration yet (like --join)."""
        self.storages[node_id] = MemoryStorage()
        return self.boot(node_id, bootstrap={})

    def info(self, node_id):
        return {"host": "sim", "peer_port": 1, "http_port": 2}

    def __getitem__(self, node_id):
        return self.nodes[node_id]

    def crash(self, node_id):
        self.down.add(node_id)

    def isolate(self, node_id):
        for other in self.nodes:
            if other != node_id:
                self.cut.update({(node_id, other), (other, node_id)})

    def heal(self):
        self.cut.clear()

    async def settle(self):
        """Delivers messages until the cluster goes quiet."""
        idle = 0
        while idle < 3:
            await asyncio.sleep(0)      # lets call_soon callbacks run
            if not self.queue:
                idle += 1
                continue
            idle = 0
            src, dst, message = self.queue.popleft()
            if (src, dst) in self.cut or src in self.down or dst in self.down or dst not in self.nodes:
                continue
            if self.drop and self.drop(src, dst, message):
                continue
            self.sent.append((src, dst, message))
            self.nodes[dst].handle_message(message)

    async def advance(self, seconds, step=0.05):
        """Moves the clock forward, ticking every running node on the way."""
        end = self.clock.now + seconds
        while self.clock.now < end - 1e-9:
            self.clock.now = min(end, self.clock.now + step)
            for node_id, node in self.nodes.items():
                if node_id not in self.down:
                    node.tick()
            await self.settle()

    async def elect(self, node_id):
        """Lets `node_id` time out before anyone else and win."""
        node = self.nodes[node_id]
        node._election_deadline = self.clock.now
        for other_id, other in self.nodes.items():
            if other_id != node_id:
                other._election_deadline = self.clock.now + 50
                other._last_leader_contact = float("-inf")
        node.tick()
        await self.settle()
        assert node.role == LEADER, f"{node_id} did not win: {node.status()}"
        return node

    async def propose(self, leader_id, op_id, **fields):
        command = dict({"op_id": op_id, "kind": "clear", "board": "main"}, **fields)
        index = self.nodes[leader_id].propose_command(command)
        await self.settle()
        return index

    def leaders(self):
        return sorted(n for n, node in self.nodes.items() if node.role == LEADER and n not in self.down)

    def terms(self):
        return {n: node.current_term for n, node in self.nodes.items()}

    def commands(self, node_id):
        """op ids applied on a node, in order."""
        return [entry["data"]["op_id"] for _, entry in self.applied[node_id] if entry["type"] == ENTRY_COMMAND]

    def log_of(self, node_id):
        log = self.nodes[node_id].log
        return [(log.term_at(i), log.entry(i)["type"]) for i in range(1, log.last_index + 1)]
