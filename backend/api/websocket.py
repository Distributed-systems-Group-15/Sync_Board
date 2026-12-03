"""WebSocket (RFC 6455) on top of asyncio streams.

Covers what the whiteboard needs: text and binary messages, fragmentation,
ping/pong and close. The server side talks to browsers; connect() is the
client side, used by the benchmark and the tests.
"""

import asyncio
import base64
import hashlib
import os
import struct
import time

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
STREAM_LIMIT = 16 * 1024 * 1024

OP_CONTINUATION = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA

CLOSE_NORMAL = 1000
CLOSE_PROTOCOL_ERROR = 1002
CLOSE_TOO_BIG = 1009


class WebSocketClosed(Exception):
    """The connection is gone, whether it was closed properly or just dropped."""


def accept_key(client_key):
    digest = hashlib.sha1((client_key + GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def handshake_response(client_key):
    return ("HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key(client_key)}\r\n"
            "\r\n").encode("ascii")


def _apply_mask(payload, mask):
    # xor as two big integers, much faster than a byte loop in python
    if not payload:
        return payload
    repeated = (mask * (len(payload) // 4 + 1))[:len(payload)]
    masked = int.from_bytes(payload, "big") ^ int.from_bytes(repeated, "big")
    return masked.to_bytes(len(payload), "big")


class WebSocket:
    def __init__(self, reader, writer, mask_outgoing=False):
        self.reader = reader
        self.writer = writer
        self.mask_outgoing = mask_outgoing      # clients have to mask, servers must not (5.3)
        self.closed = False
        self.remote_address = writer.get_extra_info("peername")
        self.last_seen = time.monotonic()       # last frame of any kind from the peer
        self._send_lock = asyncio.Lock()

    async def recv(self):
        """Returns the next complete message as text. Raises WebSocketClosed."""
        parts, size = None, 0       # parts is None between messages
        while True:
            try:
                fin, opcode, payload = await self._read_frame()
            except (OSError, asyncio.IncompleteReadError) as exc:
                self.closed = True
                raise WebSocketClosed("connection lost") from exc
            self.last_seen = time.monotonic()

            if opcode == OP_CLOSE:
                await self._fail(payload[:2] or struct.pack("!H", CLOSE_NORMAL), "closed by peer")
            if opcode == OP_PING:
                await self._send_control(OP_PONG, payload)
                continue
            if opcode == OP_PONG:
                continue

            if opcode in (OP_TEXT, OP_BINARY) and parts is None:
                parts = [payload]
            elif opcode == OP_CONTINUATION and parts is not None:
                parts.append(payload)
            else:
                await self._fail(struct.pack("!H", CLOSE_PROTOCOL_ERROR), f"unexpected frame {opcode:#x}")
            size += len(payload)
            if size > MAX_MESSAGE_BYTES:
                await self._fail(struct.pack("!H", CLOSE_TOO_BIG), "message too large")
            if fin:
                return b"".join(parts).decode("utf-8", errors="replace")

    async def _read_frame(self):
        first, second = await self.reader.readexactly(2)
        fin, opcode = bool(first & 0x80), first & 0x0F
        masked, length = bool(second & 0x80), second & 0x7F
        if length == 126:
            (length,) = struct.unpack("!H", await self.reader.readexactly(2))
        elif length == 127:
            (length,) = struct.unpack("!Q", await self.reader.readexactly(8))
        if length > MAX_MESSAGE_BYTES:
            await self._fail(struct.pack("!H", CLOSE_TOO_BIG), "frame too large")
        mask = await self.reader.readexactly(4) if masked else None
        payload = await self.reader.readexactly(length)
        return fin, opcode, _apply_mask(payload, mask) if mask else payload

    async def _fail(self, close_payload, reason):
        await self._send_control(OP_CLOSE, close_payload)
        self.closed = True
        raise WebSocketClosed(reason)

    async def send(self, text):
        await self._send_frame(OP_TEXT, text.encode("utf-8"))

    async def ping(self):
        await self._send_frame(OP_PING, b"")

    async def _send_control(self, opcode, payload):
        # answering a ping or a close must not turn a dead socket into a traceback
        try:
            await self._send_frame(opcode, payload)
        except (OSError, WebSocketClosed):
            pass

    async def _send_frame(self, opcode, payload):
        if self.closed and opcode != OP_CLOSE:
            raise WebSocketClosed("already closed")
        header = bytearray([0x80 | opcode])
        mask_bit = 0x80 if self.mask_outgoing else 0
        if len(payload) < 126:
            header.append(mask_bit | len(payload))
        elif len(payload) < 65536:
            header.append(mask_bit | 126)
            header += struct.pack("!H", len(payload))
        else:
            header.append(mask_bit | 127)
            header += struct.pack("!Q", len(payload))
        if self.mask_outgoing:
            mask = os.urandom(4)
            header += mask
            payload = _apply_mask(payload, mask)
        # one frame at a time: two senders must not interleave their bytes
        async with self._send_lock:
            self.writer.write(bytes(header))
            self.writer.write(payload)
            await self.writer.drain()

    async def close(self, code=CLOSE_NORMAL):
        """Says goodbye and closes. Safe to call more than once."""
        if self.closed:
            return
        self.closed = True
        try:
            await asyncio.wait_for(self._send_frame(OP_CLOSE, struct.pack("!H", code)), 1.0)
        except (OSError, asyncio.TimeoutError):
            pass
        self.writer.close()

    def abort(self):
        """Drops the connection without waiting for anything still in the buffer."""
        self.closed = True
        self.writer.transport.abort()


async def connect(host, port, path="/ws", timeout=5.0):
    """Opens a client connection and does the upgrade handshake."""
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port, limit=STREAM_LIMIT), timeout)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    writer.write((f"GET {path} HTTP/1.1\r\n"
                  f"Host: {host}:{port}\r\n"
                  "Upgrade: websocket\r\n"
                  "Connection: Upgrade\r\n"
                  f"Sec-WebSocket-Key: {key}\r\n"
                  "Sec-WebSocket-Version: 13\r\n"
                  "\r\n").encode("ascii"))
    try:
        await writer.drain()
        status_line = await asyncio.wait_for(reader.readline(), timeout)
        if b" 101 " not in status_line:
            raise ConnectionError(f"WebSocket upgrade refused: {status_line!r}")
        accepted = None
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout)
            if line in (b"\r\n", b"\n", b""):
                break
            name, _, value = line.decode("latin-1").partition(":")
            if name.strip().lower() == "sec-websocket-accept":
                accepted = value.strip()
        if accepted != accept_key(key):
            raise ConnectionError("WebSocket upgrade answered with the wrong accept key")
    except BaseException:
        writer.close()
        raise
    return WebSocket(reader, writer, mask_outgoing=True)
