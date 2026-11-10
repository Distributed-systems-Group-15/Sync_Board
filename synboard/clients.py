"""One connected browser (WebSocket session).

Each session has its own outgoing queue and writer task so that a slow browser can
never block the node's event loop or the Raft protocol. If a browser falls too far
behind, it is disconnected; it will reconnect and receive a fresh snapshot.
"""

from __future__ import annotations

import asyncio
import json
import logging

from .websocket import WebSocket

MAX_QUEUED_MESSAGES = 5000


class ClientSession:
    def __init__(self, ws: WebSocket, session_id: str) -> None:
        self.ws = ws
        self.session_id = session_id
        self.board = None       # board id this client is viewing
        self.user_id = None
        self.name = None
        self.color = None
        self.closed = False
        self._queue: asyncio.Queue = asyncio.Queue()
        self._writer_task = asyncio.ensure_future(self._writer())
        self.log = logging.getLogger("synboard.clients")

    def send(self, message: dict) -> None:
        if self.closed:
            return
        if self._queue.qsize() >= MAX_QUEUED_MESSAGES:
            self.log.warning("client %s is too slow, disconnecting", self.session_id)
            self.close()
            return
        self._queue.put_nowait(json.dumps(message, separators=(",", ":")))

    async def _writer(self) -> None:
        try:
            while True:
                text = await self._queue.get()
                await self.ws.send(text)
        except asyncio.CancelledError:
            pass
        except Exception:
            self.closed = True

    def close(self) -> None:
        if self.closed and self._writer_task.done():
            return
        self.closed = True
        self._writer_task.cancel()
        asyncio.ensure_future(self.ws.close())

    def describe(self) -> dict:
        return {"user": self.user_id, "name": self.name, "color": self.color}
