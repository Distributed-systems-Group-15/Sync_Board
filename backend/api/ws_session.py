"""One connected browser.

Every session has its own outgoing queue and writer task, so a browser on a
slow connection cannot hold up the node. One that falls too far behind is
disconnected; it reconnects and starts again from a fresh snapshot.
"""

import asyncio
import json
import logging
import time

from .websocket import WebSocketClosed

MAX_QUEUED_MESSAGES = 5000
PING = object()     # queue marker: send a WebSocket ping instead of a message

logger = logging.getLogger("synboard.clients")


class ClientSession:
    def __init__(self, ws, session_id):
        self.ws = ws
        self.session_id = session_id
        # filled in by the browser's "hello"
        self.board = None
        self.user_id = None
        self.name = None
        self.color = None
        self.closed = False
        self._queue = asyncio.Queue()
        self._writer = asyncio.get_running_loop().create_task(self._write_loop())

    def send(self, message):
        self.send_text(json.dumps(message, separators=(",", ":")))

    def send_text(self, text):
        """Queues something that is already JSON. Used to encode a broadcast only once."""
        if self.closed:
            return
        if self._queue.qsize() >= MAX_QUEUED_MESSAGES:
            logger.warning("browser session %s is too slow, disconnecting", self.session_id)
            self.close()
            return
        self._queue.put_nowait(text)

    def ping(self):
        if not self.closed:
            self._queue.put_nowait(PING)

    def idle_for(self):
        """Seconds since the browser last sent anything, pongs included."""
        return time.monotonic() - self.ws.last_seen

    async def _write_loop(self):
        try:
            while True:
                item = await self._queue.get()
                if item is PING:
                    await self.ws.ping()
                else:
                    await self.ws.send(item)
        except (WebSocketClosed, OSError):
            # the reading side sees the closed socket and cleans up
            self.close()

    def close(self):
        if self.closed:
            return
        self.closed = True
        self._writer.cancel()
        self.ws.abort()

    def describe(self):
        return {"user": self.user_id, "name": self.name, "color": self.color}


class Sessions:
    """The browsers connected to this node."""

    def __init__(self):
        self._sessions = set()

    def add(self, session):
        self._sessions.add(session)

    def discard(self, session):
        self._sessions.discard(session)

    def __len__(self):
        return len(self._sessions)

    def __iter__(self):
        return iter(list(self._sessions))

    def broadcast(self, board, message, exclude=None):
        """Sends to everyone looking at `board`. The message is encoded once."""
        text = json.dumps(message, separators=(",", ":"))
        for session in self:
            if session.board == board and session is not exclude:
                session.send_text(text)

    def broadcast_all(self, message):
        text = json.dumps(message, separators=(",", ":"))
        for session in self:
            session.send_text(text)
