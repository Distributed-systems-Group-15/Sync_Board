"""What a node does with the messages a browser sends over its WebSocket.

    hello   {board, user, name, color}   join a board; answered with "welcome" and a snapshot
    op      {op: {op_id, kind, ...}}     change the board; answered with "ack" or "nack"
    cursor  {x, y}                       mouse position, passed on to everyone on the board
    ping    {ts}                         answered with "pong"
"""

import asyncio
import json
import logging
import uuid

from ..board.validation import is_color
from .websocket import WebSocketClosed
from .ws_session import ClientSession

logger = logging.getLogger("synboard.node")


class BrowserGateway:
    def __init__(self, node_id, raft, board, sessions, operations, presence, status, timing):
        self.node_id = node_id
        self.raft = raft
        self.board = board
        self.sessions = sessions
        self.operations = operations
        self.presence = presence
        self.status = status
        self.timing = timing
        self._handlers = {"hello": self._hello, "op": self._op, "cursor": self._cursor, "ping": self._ping}

    async def handle(self, ws):
        """Runs for as long as one browser stays connected."""
        session = ClientSession(ws, uuid.uuid4().hex[:8])
        logger.info("browser session %s connected from %s", session.session_id, ws.remote_address)
        try:
            while True:
                message = _parse(await ws.recv())
                handler = self._handlers.get(message.get("t")) if message else None
                # nothing is accepted before the browser has said which board it is on
                if handler and (session.board is not None or handler == self._hello):
                    handler(session, message)
        except WebSocketClosed:
            pass
        finally:
            self.sessions.discard(session)
            session.close()
            logger.info("browser session %s (%s) disconnected", session.session_id, session.name)

    def _hello(self, session, message):
        session.board = _text(message.get("board"), "main", 64)
        session.user_id = _text(message.get("user"), session.session_id, 64)
        session.name = _text(message.get("name"), "anonymous", 40)
        session.color = message["color"] if is_color(message.get("color")) else "#888888"
        self.sessions.add(session)
        # The snapshot and every later "applied" come from the same event loop,
        # so the browser sees each state after `index` exactly once, in order.
        session.send({"t": "welcome", "node": self.node_id, "board": session.board,
                      "index": self.raft.last_applied, "objects": self.board.snapshot(session.board),
                      "cluster": self.status.cluster()})
        logger.info("user '%s' joined board '%s' (session %s)", session.name, session.board, session.session_id)

    def _op(self, session, message):
        self.operations.submit(session, message.get("op"))

    def _cursor(self, session, message):
        self.presence.cursor_moved(session, message.get("x"), message.get("y"))

    def _ping(self, session, message):
        session.send({"t": "pong", "ts": message.get("ts")})

    def cluster_changed(self):
        self.sessions.broadcast_all({"t": "cluster", "cluster": self.status.cluster()})

    async def housekeeping_loop(self):
        """Pushes the node status to every browser and drops browsers that went away silently."""
        last_ping = 0.0
        while True:
            await asyncio.sleep(self.timing.presence_interval)
            try:
                self.sessions.broadcast_all(dict(self.status.short(), t="status"))
                last_ping += self.timing.presence_interval
                if last_ping >= self.timing.keepalive_interval:
                    last_ping = 0.0
                    self._check_browsers()
            except Exception:
                logger.exception("error in browser housekeeping")

    def _check_browsers(self):
        # A laptop that closes its lid sends no FIN. Without this its user would
        # stay in the online list until the operating system gives up on the socket.
        for session in self.sessions:
            if session.idle_for() > self.timing.keepalive_timeout:
                logger.info("browser session %s (%s) stopped answering, dropping it",
                            session.session_id, session.name)
                session.close()
            else:
                session.ping()


def _parse(text):
    """The message as a dict, or None for anything else."""
    try:
        # browsers cannot read NaN/Infinity back, so turn them into null right away
        message = json.loads(text, parse_constant=lambda name: None)
    except ValueError:
        return None
    return message if isinstance(message, dict) else None


def _text(value, default, limit):
    return value[:limit] if isinstance(value, str) and value else default
