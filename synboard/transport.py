"""Node-to-node message passing.

Every server node listens on its *peer port* for TCP connections. Messages are
JSON objects, one per line ("JSON lines"). Communication is one-way and
asynchronous: a node opens its own outgoing connection to every peer it sends to,
and receives on the connections that peers opened towards it. Replies (e.g.
``AppendEntriesReply``) are just new messages in the other direction. This matches
Raft's assumption of an unreliable, asynchronous network: messages may be lost
(e.g. while a peer is down) and Raft retries them itself.

Every message is stamped with ``src`` (sender id) and ``src_addr`` (sender's peer
address) so that a node can reply to a node it has never heard of before (needed
when a brand new node joins the cluster).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Callable, Dict, Optional, Tuple

STREAM_LIMIT = 16 * 1024 * 1024
SEND_QUEUE_SIZE = 5000
CONNECT_TIMEOUT = 1.0
RECONNECT_BACKOFF = 0.5

Address = Tuple[str, int]


class PeerTransport:
    def __init__(self, node_id: str, bind_host: str, peer_port: int, advertise_addr: Address,
                 on_message: Callable[[dict], None]) -> None:
        self.node_id = node_id
        self.bind_host = bind_host
        self.peer_port = peer_port
        self.advertise_addr = advertise_addr
        self.on_message = on_message
        self.log = logging.getLogger("synboard.transport")

        self.addresses: Dict[str, Address] = {}         # peer id -> (host, peer_port)
        self.last_heard: Dict[str, float] = {}          # peer id -> monotonic time of last message
        self.connected: Dict[str, bool] = {}            # peer id -> outgoing connection is up
        self._queues: Dict[str, asyncio.Queue] = {}     # peer id -> outgoing message queue
        self._senders: Dict[str, asyncio.Task] = {}     # peer id -> sender task
        self.messages_sent = 0
        self.messages_received = 0
        self._server: Optional[asyncio.AbstractServer] = None

    # ------------------------------------------------------------------ setup
    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._on_incoming_connection, self.bind_host, self.peer_port, limit=STREAM_LIMIT)
        self.log.info("peer transport listening on %s:%d (advertised as %s:%d)",
                      self.bind_host, self.peer_port, *self.advertise_addr)

    def set_members(self, members: Dict[str, dict]) -> None:
        """Update the address book from the current cluster configuration."""
        for peer_id, info in members.items():
            if peer_id != self.node_id:
                self.addresses[peer_id] = (info["host"], int(info["peer_port"]))

    def learn_address(self, peer_id: str, addr: Address) -> None:
        if peer_id != self.node_id and peer_id not in self.addresses:
            self.addresses[peer_id] = (addr[0], int(addr[1]))
            self.log.info("learned address of %s: %s:%d", peer_id, addr[0], int(addr[1]))

    # ------------------------------------------------------------------ sending
    def send(self, peer_id: str, message: dict) -> None:
        """Queue a message for a peer. Never blocks; drops the message if impossible."""
        if peer_id == self.node_id:
            return
        if peer_id not in self.addresses:
            self.log.debug("dropping %s to unknown peer %s", message.get("type"), peer_id)
            return
        queue = self._queues.get(peer_id)
        if queue is None:
            queue = asyncio.Queue(maxsize=SEND_QUEUE_SIZE)
            self._queues[peer_id] = queue
            self._senders[peer_id] = asyncio.ensure_future(self._sender_loop(peer_id, queue))
        try:
            queue.put_nowait(self._encode(message))
        except asyncio.QueueFull:
            self.log.warning("send queue to %s full, dropping %s", peer_id, message.get("type"))

    def send_to_address(self, addr: Address, message: dict) -> None:
        """One-shot message to an address whose node id we do not know yet (cluster join)."""
        asyncio.ensure_future(self._send_once(addr, self._encode(message)))

    def _encode(self, message: dict) -> bytes:
        message = dict(message)
        message["src"] = self.node_id
        message["src_addr"] = list(self.advertise_addr)
        return (json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8")

    async def _send_once(self, addr: Address, line: bytes) -> None:
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(addr[0], addr[1], limit=STREAM_LIMIT), CONNECT_TIMEOUT)
            writer.write(line)
            await writer.drain()
            writer.close()
        except (OSError, asyncio.TimeoutError) as exc:
            self.log.warning("could not reach %s:%d: %s", addr[0], addr[1], exc)

    async def _sender_loop(self, peer_id: str, queue: asyncio.Queue) -> None:
        """Keep one outgoing TCP connection per peer and write queued messages to it."""
        writer: Optional[asyncio.StreamWriter] = None
        while True:
            line = await queue.get()
            if writer is None:
                host, port = self.addresses[peer_id]
                try:
                    _, writer = await asyncio.wait_for(
                        asyncio.open_connection(host, port, limit=STREAM_LIMIT), CONNECT_TIMEOUT)
                    self._set_connected(peer_id, True)
                except (OSError, asyncio.TimeoutError):
                    self._set_connected(peer_id, False)
                    # Peer unreachable: drop everything queued (Raft will resend fresh
                    # state later) and back off before the next attempt.
                    while not queue.empty():
                        queue.get_nowait()
                    await asyncio.sleep(RECONNECT_BACKOFF)
                    continue
            try:
                writer.write(line)
                self.messages_sent += 1
                if writer.transport.get_write_buffer_size() > 1024 * 1024:
                    await writer.drain()
                elif queue.empty():
                    await writer.drain()
            except (OSError, ConnectionError):
                self._set_connected(peer_id, False)
                try:
                    writer.close()
                except Exception:
                    pass
                writer = None

    def _set_connected(self, peer_id: str, is_up: bool) -> None:
        if self.connected.get(peer_id) != is_up:
            self.connected[peer_id] = is_up
            if is_up:
                self.log.info("connected to peer %s at %s:%d", peer_id, *self.addresses[peer_id])
            else:
                self.log.warning("peer %s at %s:%d is unreachable", peer_id, *self.addresses[peer_id])

    # ------------------------------------------------------------------ receiving
    async def _on_incoming_connection(self, reader: asyncio.StreamReader,
                                      writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                try:
                    message = json.loads(line)
                except ValueError:
                    self.log.warning("malformed message from %s", writer.get_extra_info("peername"))
                    continue
                src = message.get("src")
                if src:
                    self.last_heard[src] = time.monotonic()
                    if message.get("src_addr"):
                        self.learn_address(src, tuple(message["src_addr"]))
                self.messages_received += 1
                try:
                    self.on_message(message)
                except Exception:
                    self.log.exception("error while handling %s from %s", message.get("type"), src)
        except (ConnectionError, asyncio.IncompleteReadError, ValueError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    # ------------------------------------------------------------------ status
    def peer_status(self) -> Dict[str, dict]:
        now = time.monotonic()
        result = {}
        for peer_id, (host, port) in self.addresses.items():
            heard = self.last_heard.get(peer_id)
            result[peer_id] = {
                "address": f"{host}:{port}",
                "connected": self.connected.get(peer_id, False),
                "last_heard_s": round(now - heard, 2) if heard else None,
            }
        return result
