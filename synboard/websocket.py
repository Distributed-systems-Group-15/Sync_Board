"""Minimal RFC 6455 WebSocket implementation on top of asyncio streams.

Only the parts needed by SynBoard are implemented: text/binary messages,
fragmentation, ping/pong and close. Used on the server side (browser <-> node)
and on the client side by ``scripts/benchmark.py``.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import struct
from typing import Optional, Tuple

WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
STREAM_LIMIT = 16 * 1024 * 1024

OP_CONTINUATION = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA


class WebSocketClosed(Exception):
    """Raised when the connection is closed (cleanly or not)."""


def compute_accept_key(client_key: str) -> str:
    """Value of the ``Sec-WebSocket-Accept`` header for a given client key."""
    digest = hashlib.sha1((client_key + WEBSOCKET_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def handshake_response(client_key: str) -> bytes:
    """HTTP 101 response that upgrades an HTTP connection to a WebSocket."""
    return (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {compute_accept_key(client_key)}\r\n"
        "\r\n"
    ).encode("ascii")


def _apply_mask(payload: bytes, mask: bytes) -> bytes:
    """XOR the payload with the 4-byte mask (fast big-integer trick)."""
    length = len(payload)
    if length == 0:
        return payload
    repeated_mask = (mask * (length // 4 + 1))[:length]
    masked = int.from_bytes(payload, "big") ^ int.from_bytes(repeated_mask, "big")
    return masked.to_bytes(length, "big")


class WebSocket:
    """A WebSocket connection over an asyncio (reader, writer) pair.

    ``mask_outgoing`` must be True on the client side (RFC 6455 section 5.3).
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 mask_outgoing: bool = False) -> None:
        self.reader = reader
        self.writer = writer
        self.mask_outgoing = mask_outgoing
        self.closed = False
        self.remote_address = writer.get_extra_info("peername")
        self._send_lock = asyncio.Lock()

    # ------------------------------------------------------------------ receiving
    async def recv(self) -> str:
        """Return the next complete text message (binary is decoded as UTF-8)."""
        fragments = []
        total = 0
        while True:
            try:
                fin, opcode, payload = await self._read_frame()
            except (asyncio.IncompleteReadError, ConnectionError) as exc:
                self.closed = True
                raise WebSocketClosed("connection lost") from exc

            if opcode == OP_CLOSE:
                try:
                    await self._send_frame(OP_CLOSE, payload[:2])
                except Exception:
                    pass
                self.closed = True
                raise WebSocketClosed("closed by peer")
            if opcode == OP_PING:
                await self._send_frame(OP_PONG, payload)
                continue
            if opcode == OP_PONG:
                continue
            if opcode in (OP_TEXT, OP_BINARY):
                fragments = [payload]
                total = len(payload)
            elif opcode == OP_CONTINUATION:
                fragments.append(payload)
                total += len(payload)
            else:
                self.closed = True
                raise WebSocketClosed(f"unsupported opcode {opcode}")

            if total > MAX_MESSAGE_BYTES:
                self.closed = True
                raise WebSocketClosed("message too large")
            if fin:
                return b"".join(fragments).decode("utf-8", errors="replace")

    async def _read_frame(self) -> Tuple[bool, int, bytes]:
        first, second = await self.reader.readexactly(2)
        fin = bool(first & 0x80)
        opcode = first & 0x0F
        masked = bool(second & 0x80)
        length = second & 0x7F
        if length == 126:
            (length,) = struct.unpack("!H", await self.reader.readexactly(2))
        elif length == 127:
            (length,) = struct.unpack("!Q", await self.reader.readexactly(8))
        if length > MAX_MESSAGE_BYTES:
            raise WebSocketClosed("frame too large")
        mask: Optional[bytes] = await self.reader.readexactly(4) if masked else None
        payload = await self.reader.readexactly(length)
        if mask:
            payload = _apply_mask(payload, mask)
        return fin, opcode, payload

    # ------------------------------------------------------------------ sending
    async def send(self, text: str) -> None:
        await self._send_frame(OP_TEXT, text.encode("utf-8"))

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self.closed and opcode != OP_CLOSE:
            raise WebSocketClosed("already closed")
        header = bytearray([0x80 | opcode])
        mask_bit = 0x80 if self.mask_outgoing else 0x00
        length = len(payload)
        if length < 126:
            header.append(mask_bit | length)
        elif length < 65536:
            header.append(mask_bit | 126)
            header += struct.pack("!H", length)
        else:
            header.append(mask_bit | 127)
            header += struct.pack("!Q", length)
        if self.mask_outgoing:
            mask = os.urandom(4)
            header += mask
            payload = _apply_mask(payload, mask)
        # The lock keeps concurrent senders from interleaving drain() calls.
        async with self._send_lock:
            self.writer.write(bytes(header) + payload)
            await self.writer.drain()

    async def close(self, code: int = 1000) -> None:
        if self.closed:
            return
        try:
            await self._send_frame(OP_CLOSE, struct.pack("!H", code))
        except Exception:
            pass
        self.closed = True
        try:
            self.writer.close()
        except Exception:
            pass


async def connect(host: str, port: int, path: str = "/ws", timeout: float = 5.0) -> WebSocket:
    """Open a client-side WebSocket connection (used by the benchmark tool)."""
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port, limit=STREAM_LIMIT), timeout)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    request = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n"
    )
    writer.write(request.encode("ascii"))
    await writer.drain()
    status_line = await asyncio.wait_for(reader.readline(), timeout)
    if b" 101 " not in status_line:
        writer.close()
        raise ConnectionError(f"WebSocket upgrade failed: {status_line!r}")
    while True:  # skip the response headers
        line = await reader.readline()
        if line in (b"\r\n", b"\n", b""):
            break
    return WebSocket(reader, writer, mask_outgoing=True)
