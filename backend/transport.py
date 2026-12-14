"""Messages between nodes: one JSON object per line over TCP.

A node keeps one outgoing connection per peer and accepts incoming ones on
its peer port. There are no request/response pairs, a reply is simply a
message in the other direction. Messages can get lost (a peer is down, a
queue is full); Raft is built for that and sends again.
TCP still keeps the order of messages on each connection.
"""

import asyncio
import json
import logging
import time

STREAM_LIMIT = 16 * 1024 * 1024     # longest line we read
SEND_QUEUE_SIZE = 5000
WRITE_BUFFER_LIMIT = 1024 * 1024    # wait for the socket once this much is buffered
CONNECT_TIMEOUT = 1.0
SEND_TIMEOUT = 2.0                  # a peer that takes no data for this long counts as gone
RECONNECT_DELAY = 0.5

logger = logging.getLogger("synboard.transport")


class PeerTransport:
    def __init__(self, node_id, bind_host, peer_port, advertise_addr, on_message=None):
        self.node_id = node_id
        self.bind_host = bind_host
        self.peer_port = peer_port
        self.advertise_addr = tuple(advertise_addr)
        self.on_message = on_message

        self.addresses = {}         # peer id -> (host, port)
        self.connected = {}         # peer id -> is our connection to it up
        self.last_heard = {}        # peer id -> when its last message arrived
        self.messages_sent = 0
        self.messages_received = 0

        self._queues = {}
        self._tasks = {}            # peer id -> sender task
        self._one_shots = set()
        self._readers = {}          # reader task -> its writer, for stop()
        self._last_drop_warning = {}
        self._server = None
        self._running = True

    async def start(self):
        self._server = await asyncio.start_server(
            self._read_connection, self.bind_host, self.peer_port, limit=STREAM_LIMIT)
        logger.info("peer transport listening on %s:%d (advertised as %s:%d)",
                    self.bind_host, self.peer_port, *self.advertise_addr)

    async def stop(self):
        self._running = False
        if self._server:
            self._server.close()
        for writer in list(self._readers.values()):
            _close(writer)
        tasks = list(self._tasks.values()) + list(self._one_shots) + list(self._readers)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def set_members(self, members):
        """Takes the addresses from a cluster configuration. These always win."""
        for peer_id, info in members.items():
            if peer_id != self.node_id:
                self.addresses[peer_id] = (info["host"], int(info["peer_port"]))

    def learn_address(self, peer_id, addr):
        # Only for peers we know nothing about (a node that is about to join).
        # A known peer keeps its configured address whatever it claims.
        if peer_id != self.node_id and peer_id not in self.addresses:
            self.addresses[peer_id] = (addr[0], int(addr[1]))
            logger.info("learned address of %s: %s:%d", peer_id, addr[0], int(addr[1]))

    def send(self, peer_id, message):
        """Queues a message. Never blocks; drops it if the peer cannot take it."""
        if peer_id == self.node_id or not self._running:
            return
        if peer_id not in self.addresses:
            logger.debug("no address for %s, dropping %s", peer_id, message.get("type"))
            return
        queue = self._queues.get(peer_id)
        if queue is None:
            queue = self._queues[peer_id] = asyncio.Queue(maxsize=SEND_QUEUE_SIZE)
        task = self._tasks.get(peer_id)
        if task is None or task.done():
            self._tasks[peer_id] = asyncio.get_running_loop().create_task(self._send_loop(peer_id, queue))
        try:
            queue.put_nowait(self._encode(message))
        except asyncio.QueueFull:
            now = time.monotonic()
            if now - self._last_drop_warning.get(peer_id, float("-inf")) > 5.0:
                self._last_drop_warning[peer_id] = now
                logger.warning("send queue to %s is full, dropping messages", peer_id)

    def send_to_address(self, addr, message):
        """One message to an address whose node id we do not know yet (joining)."""
        if not self._running:
            return
        task = asyncio.get_running_loop().create_task(self._send_once(tuple(addr), self._encode(message)))
        self._one_shots.add(task)       # the loop only keeps weak references to tasks
        task.add_done_callback(self._one_shots.discard)

    def heard_within(self, peer_id, seconds):
        heard = self.last_heard.get(peer_id)
        return heard is not None and time.monotonic() - heard < seconds

    def peer_status(self):
        now = time.monotonic()
        status = {}
        for peer_id, (host, port) in self.addresses.items():
            heard = self.last_heard.get(peer_id)
            status[peer_id] = {"address": f"{host}:{port}",
                               "connected": self.connected.get(peer_id, False),
                               "last_heard_s": round(now - heard, 2) if heard else None}
        return status

    def _encode(self, message):
        # src_addr lets the receiver answer a node it has never heard of
        stamped = dict(message, src=self.node_id, src_addr=list(self.advertise_addr))
        return (json.dumps(stamped, separators=(",", ":")) + "\n").encode()

    async def _send_loop(self, peer_id, queue):
        writer, connected_to = None, None
        try:
            while self._running:
                line = await queue.get()
                address = self.addresses[peer_id]
                if writer is not None and address != connected_to:
                    writer = _close(writer)         # the peer has a new address
                if writer is None:
                    writer = await self._connect(peer_id, address)
                    if writer is None:
                        # Nobody there. What is queued is stale by the time the
                        # peer is back, so drop it and try again in a moment.
                        _empty(queue)
                        await asyncio.sleep(RECONNECT_DELAY)
                        continue
                    connected_to = address
                try:
                    writer.write(line)
                    self.messages_sent += 1
                    if queue.empty() or writer.transport.get_write_buffer_size() > WRITE_BUFFER_LIMIT:
                        await asyncio.wait_for(writer.drain(), SEND_TIMEOUT)
                except asyncio.TimeoutError:
                    # the peer stopped reading; whatever is queued is old news by now
                    self._set_connected(peer_id, False)
                    writer.transport.abort()    # close() would wait for the stuck buffer
                    writer = None
                    _empty(queue)
                except OSError:
                    self._set_connected(peer_id, False)
                    writer = _close(writer)
        finally:
            _close(writer)

    async def _connect(self, peer_id, address):
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(address[0], address[1], limit=STREAM_LIMIT), CONNECT_TIMEOUT)
        except (OSError, asyncio.TimeoutError, ValueError, OverflowError):
            self._set_connected(peer_id, False)
            return None
        self._set_connected(peer_id, True)
        return writer

    async def _send_once(self, addr, line):
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(addr[0], addr[1], limit=STREAM_LIMIT), CONNECT_TIMEOUT)
        except (OSError, asyncio.TimeoutError, ValueError, OverflowError) as exc:
            logger.warning("could not reach %s:%s: %s", addr[0], addr[1], exc or type(exc).__name__)
            return
        try:
            writer.write(line)
            await asyncio.wait_for(writer.drain(), SEND_TIMEOUT)
        except (OSError, asyncio.TimeoutError):
            pass
        finally:
            _close(writer)

    def _set_connected(self, peer_id, is_up):
        if self.connected.get(peer_id) == is_up:
            return
        self.connected[peer_id] = is_up
        host, port = self.addresses[peer_id]
        if is_up:
            logger.info("connected to peer %s at %s:%d", peer_id, host, port)
        else:
            logger.warning("peer %s at %s:%d is unreachable", peer_id, host, port)

    async def _read_connection(self, reader, writer):
        task = asyncio.current_task()
        self._readers[task] = writer
        peer = writer.get_extra_info("peername")
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                self._handle_line(line, peer)
        except ValueError:
            # readline() gives up on a line longer than STREAM_LIMIT
            logger.warning("closing connection from %s: message over %d bytes", peer, STREAM_LIMIT)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            self._readers.pop(task, None)
            _close(writer)

    def _handle_line(self, line, peer):
        try:
            message = json.loads(line)
        except ValueError:
            message = None
        if not isinstance(message, dict):
            logger.warning("malformed message from %s", peer)
            return
        src, addr = message.get("src"), message.get("src_addr")
        if isinstance(src, str):
            self.last_heard[src] = time.monotonic()
            if isinstance(addr, list) and len(addr) == 2 and isinstance(addr[1], int):
                self.learn_address(src, addr)
        self.messages_received += 1
        try:
            self.on_message(message)
        except Exception:
            logger.exception("error while handling %s from %s", message.get("type"), src)


def _close(writer):
    if writer is not None:
        try:
            writer.close()
        except Exception:
            pass
    return None


def _empty(queue):
    while not queue.empty():
        queue.get_nowait()
