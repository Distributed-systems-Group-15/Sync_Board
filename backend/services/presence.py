"""Who is online, where their cursors are and which nodes are alive.

None of this goes through Raft. Nodes tell each other once a second, cursors
at once, and a lost message is replaced by the next one. Consensus would
only add latency here.
"""

import asyncio
import logging
import time

from ..board.validation import is_number
from .messages import CURSOR, PRESENCE

logger = logging.getLogger("synboard.node")


class PresenceService:
    def __init__(self, node_id, raft, transport, sessions, timing):
        self.node_id = node_id
        self.raft = raft
        self.transport = transport
        self.sessions = sessions
        self.timing = timing
        self.peers = {}             # node id -> {"time", "users", "role"}
        self._one_way = set()       # peers we hear but cannot connect to (already logged)

    def alive_peers(self):
        return sorted(self.peers)

    def on_presence(self, message):
        src = message["src"]
        users = [user for user in message.get("users", []) if isinstance(user, dict)]
        if src not in self.peers:
            logger.info("node %s is alive (presence received, role=%s)", src, message.get("role"))
        self.peers[src] = {"time": time.monotonic(), "users": users, "role": message.get("role")}

    def cursor_moved(self, session, x, y):
        if not (is_number(x) and is_number(y)):
            return
        cursor = {"t": "cursor", "user": session.user_id, "name": session.name, "color": session.color,
                  "board": session.board, "node": self.node_id, "x": x, "y": y}
        self.sessions.broadcast(session.board, cursor, exclude=session)
        self._send_to_members({"type": CURSOR, "cursor": cursor})

    def on_cursor(self, message):
        cursor = message.get("cursor")
        if isinstance(cursor, dict) and cursor.get("board"):
            self.sessions.broadcast(cursor["board"], cursor)

    async def run(self):
        while True:
            await asyncio.sleep(self.timing.presence_interval)
            try:
                self._announce()
                self._forget_silent_peers()
                self._check_links()
                self._push_user_lists()
            except Exception:
                logger.exception("error in presence loop")

    def _local_users(self):
        return [dict(session.describe(), board=session.board) for session in self.sessions]

    def _announce(self):
        self._send_to_members({"type": PRESENCE, "users": self._local_users(),
                               "role": self.raft.role, "term": self.raft.current_term})

    def _forget_silent_peers(self):
        now = time.monotonic()
        for peer, seen in list(self.peers.items()):
            if now - seen["time"] > self.timing.presence_ttl:
                del self.peers[peer]
                logger.warning("no presence from node %s for %.1fs - suspected DOWN",
                               peer, self.timing.presence_ttl)

    def _check_links(self):
        # A peer whose firewall blocks incoming connections looks alive (we
        # hear it) but never gets our messages. Say so once, it is hard to spot.
        for peer in self.peers:
            broken = self.transport.connected.get(peer) is False
            if broken and peer not in self._one_way:
                host, port = self.transport.addresses.get(peer, ("?", 0))
                logger.warning("node %s reaches us but we cannot connect to it at %s:%s - "
                               "is a firewall on that machine blocking incoming connections?",
                               peer, host, port)
                self._one_way.add(peer)
            elif not broken:
                self._one_way.discard(peer)

    def _push_user_lists(self):
        by_board = {}
        for user in self._local_users():
            by_board.setdefault(user["board"], []).append(dict(user, node=self.node_id))
        for peer, seen in self.peers.items():
            for user in seen["users"]:
                by_board.setdefault(user.get("board"), []).append(dict(user, node=peer))
        for board, users in by_board.items():
            self.sessions.broadcast(board, {"t": "presence", "users": users})

    def _send_to_members(self, message):
        for peer in self.raft.members:
            if peer != self.node_id:
                self.transport.send(peer, message)
