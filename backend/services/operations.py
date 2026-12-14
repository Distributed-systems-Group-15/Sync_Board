"""Board operations: from a browser to the leader, into the log, and back.

    browser --op--> this node --ClientRequest--> leader --Raft--> committed
    every node applies the entry and sends "applied" to its own browsers;
    the node the operation came in on also sends the "ack" to its author
"""

import asyncio
import logging
import time
from collections import deque

from ..board import validate_op
from ..board.validation import is_id
from ..raft import ENTRY_COMMAND, ENTRY_CONFIG
from .messages import CLIENT_REQUEST, MAX_HOPS

MAX_PENDING_OPS = 10_000

logger = logging.getLogger("synboard.node")


class PendingOp:
    def __init__(self, command, session):
        self.command = command
        self.session = session
        self.created = time.monotonic()
        self.sent_at = self.created
        self.retried = False


class OperationService:
    def __init__(self, node_id, raft, board, transport, sessions, timing):
        self.node_id = node_id
        self.raft = raft
        self.board = board
        self.transport = transport
        self.sessions = sessions
        self.timing = timing
        self.pending = {}                           # op_id -> PendingOp, until committed
        self.ack_latencies_ms = deque(maxlen=1000)
        self.apply_times = deque(maxlen=20000)
        self._on_disk_at_start = raft.log.last_index

    def submit(self, session, op):
        """An operation a browser sent us.

        Validated here, forwarded to the leader in a ClientRequest if we are
        not the leader, replicated with AppendEntries, and once a majority
        has stored it every node applies it (on_entry_applied).
        """
        op_id = op.get("op_id") if isinstance(op, dict) else None
        error = validate_op(op) or (None if is_id(op_id) else "missing op_id")
        if error:
            session.send({"t": "nack", "op_id": op_id, "reason": error})
            return
        if self.board.has_applied(op_id):
            # sent again after a reconnect, but it went through the first time
            session.send({"t": "ack", "op_id": op_id, "index": None, "latency_ms": None})
            return
        if op_id in self.pending:
            self.pending[op_id].session = session
            return
        if len(self.pending) >= MAX_PENDING_OPS:
            session.send({"t": "nack", "op_id": op_id, "reason": "node is busy, try again"})
            return
        # board and user come from the session, not from what the browser claims
        command = dict(op, board=session.board, user=session.user_id)
        self.pending[op_id] = PendingOp(command, session)
        self._send_to_leader(op_id)

    def _send_to_leader(self, op_id):
        pending = self.pending[op_id]
        pending.sent_at = time.monotonic()
        leader = self.raft.leader_id
        if self.raft.is_leader():
            self.raft.propose_command(pending.command)
        elif leader and leader != self.node_id:
            self.transport.send(leader, {"type": CLIENT_REQUEST, "command": pending.command, "hops": 0})
        # no leader right now: retry_loop tries again

    def on_forwarded(self, message):
        """A ClientRequest from another node."""
        hops, leader = message.get("hops", 0), self.raft.leader_id
        if self.raft.is_leader():
            self.raft.propose_command(message["command"])
        elif leader and leader != self.node_id and hops < MAX_HOPS:
            self.transport.send(leader, dict(message, hops=hops + 1))

    def on_entry_applied(self, index, entry):
        """Raft calls this for every committed entry, in log order."""
        if entry["type"] == ENTRY_CONFIG:
            logger.info("committed membership configuration at index %d: %s",
                        index, sorted(entry["data"]["members"]))
        if entry["type"] != ENTRY_COMMAND:
            return
        command = entry["data"]
        op_id, board_id = command.get("op_id"), command.get("board", "main")
        if self.board.apply(index, command):
            self.apply_times.append(time.monotonic())
            # a restarted node goes through its whole log again, keep that out of the log file
            replay = index <= self._on_disk_at_start
            logger.log(logging.DEBUG if replay else logging.INFO, "applied #%d %-6s board=%s op=%s by %s",
                       index, command.get("kind"), board_id, op_id, command.get("user"))
            if index == self._on_disk_at_start:
                logger.info("replayed %d log entries from disk", index)
            self.sessions.broadcast(board_id, {"t": "applied", "index": index, "op": command})

        pending = self.pending.pop(op_id, None)
        if pending:
            latency_ms = (time.monotonic() - pending.created) * 1000
            self.ack_latencies_ms.append(latency_ms)
            pending.session.send({"t": "ack", "op_id": op_id, "index": index,
                                  "latency_ms": round(latency_ms, 1)})

    async def retry_loop(self):
        while True:
            await asyncio.sleep(min(0.25, self.timing.op_retry / 2))
            try:
                self._retry_pending()
            except Exception:
                logger.exception("error while retrying operations")

    def _retry_pending(self):
        now = time.monotonic()
        for op_id, pending in list(self.pending.items()):
            if op_id not in self.pending:
                continue        # committed while we were going through the list
            if now - pending.created > self.timing.op_timeout:
                del self.pending[op_id]
                pending.session.send({"t": "nack", "op_id": op_id,
                                      "reason": "timed out: no majority available"})
                logger.warning("op %s timed out waiting for commit", op_id)
            elif now - pending.sent_at > self.timing.op_retry:
                if not pending.retried:
                    pending.retried = True
                    logger.info("op %s is not committed yet, sending it again (leader=%s)",
                                op_id, self.raft.leader_id)
                self._send_to_leader(op_id)
