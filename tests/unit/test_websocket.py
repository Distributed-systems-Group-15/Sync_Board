import asyncio
import struct
import time
import unittest
from unittest import mock

from synboard.api import websocket
from synboard.api.websocket import (CLOSE_PROTOCOL_ERROR, CLOSE_TOO_BIG, OP_CLOSE, OP_CONTINUATION, OP_PING,
                                    OP_PONG, OP_TEXT, WebSocket, WebSocketClosed, accept_key, connect,
                                    handshake_response)

from ..support import eventually, free_port


def frame(opcode, payload=b"", fin=True, mask=b"\x01\x02\x03\x04"):
    """A client frame built by hand, for sending things connect() never would."""
    head = bytes([(0x80 if fin else 0) | opcode])
    if len(payload) < 126:
        head += bytes([0x80 | len(payload)])
    elif len(payload) < 65536:
        head += bytes([0x80 | 126]) + struct.pack("!H", len(payload))
    else:
        head += bytes([0x80 | 127]) + struct.pack("!Q", len(payload))
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return head + mask + masked


async def read_server_frame(reader):
    first, second = await reader.readexactly(2)
    length = second & 0x7F
    if length == 126:
        (length,) = struct.unpack("!H", await reader.readexactly(2))
    return first & 0x0F, bool(second & 0x80), await reader.readexactly(length)


class WebSocketTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.port = free_port()
        self.server_sockets = []

        async def accept(reader, writer):
            request = await reader.readuntil(b"\r\n\r\n")
            key = [line.split(b":")[1].strip() for line in request.split(b"\r\n")
                   if line.lower().startswith(b"sec-websocket-key")][0].decode()
            writer.write(handshake_response(key))
            self.server_sockets.append(WebSocket(reader, writer))

        self.listener = await asyncio.start_server(accept, "127.0.0.1", self.port, limit=websocket.STREAM_LIMIT)

    async def asyncTearDown(self):
        self.listener.close()
        for ws in self.server_sockets + getattr(self, "clients", []):
            ws.abort()
        await asyncio.sleep(0)

    async def pair(self):
        before = len(self.server_sockets)
        client = await connect("127.0.0.1", self.port)
        self.clients = getattr(self, "clients", []) + [client]
        await eventually(lambda: len(self.server_sockets) > before)
        return client, self.server_sockets[-1]

    async def raw(self):
        """A connection where the test writes the client frames itself."""
        before = len(self.server_sockets)
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(b"GET /ws HTTP/1.1\r\nUpgrade: websocket\r\nSec-WebSocket-Key: abc\r\n\r\n")
        await reader.readuntil(b"\r\n\r\n")
        await eventually(lambda: len(self.server_sockets) > before)
        self.addCleanup(writer.close)
        return reader, writer, self.server_sockets[-1]


class Messages(WebSocketTest):
    async def test_text_both_ways(self):
        client, server = await self.pair()
        await client.send("hello")
        self.assertEqual(await server.recv(), "hello")
        await server.send("hi there")
        self.assertEqual(await client.recv(), "hi there")

    async def test_unicode_and_empty(self):
        client, server = await self.pair()
        for text in ("", "päivää ✎ 你好 🙂", "x"):
            await client.send(text)
            self.assertEqual(await server.recv(), text)

    async def test_every_length_encoding(self):
        client, server = await self.pair()
        for size in (125, 126, 127, 65535, 65536, 300_000):
            await client.send("a" * size)
            self.assertEqual(len(await server.recv()), size, size)
            await server.send("b" * size)
            self.assertEqual(len(await client.recv()), size, size)

    async def test_concurrent_senders_do_not_mix_frames(self):
        client, server = await self.pair()
        texts = [str(i) * 5000 for i in range(30)]
        await asyncio.gather(*(server.send(text) for text in texts))
        received = [await client.recv() for _ in texts]
        self.assertEqual(sorted(received), sorted(texts))

    async def test_client_masks_and_server_does_not(self):
        reader, writer, server = await self.raw()
        await server.send("plain")
        opcode, masked, payload = await read_server_frame(reader)
        self.assertEqual((opcode, masked, payload), (OP_TEXT, False, b"plain"))

        client, server = await self.pair()
        self.assertTrue(client.mask_outgoing)
        self.assertFalse(server.mask_outgoing)

    async def test_fragmented_message(self):
        _, writer, server = await self.raw()
        writer.write(frame(OP_TEXT, b"one ", fin=False) + frame(OP_CONTINUATION, b"two ", fin=False))
        writer.write(frame(OP_PING, b"in between"))        # control frames may come in the middle
        writer.write(frame(OP_CONTINUATION, b"three"))
        self.assertEqual(await server.recv(), "one two three")


class ControlFrames(WebSocketTest):
    async def test_ping_is_answered(self):
        reader, writer, server = await self.raw()
        receiving = asyncio.ensure_future(server.recv())
        writer.write(frame(OP_PING, b"are you there"))
        opcode, _, payload = await read_server_frame(reader)
        self.assertEqual((opcode, payload), (OP_PONG, b"are you there"))
        receiving.cancel()

    async def test_pong_counts_as_a_sign_of_life(self):
        client, server = await self.pair()
        server.last_seen -= 100
        receiving = asyncio.ensure_future(server.recv())
        client_reading = asyncio.ensure_future(client.recv())      # answers the ping
        await server.ping()
        await eventually(lambda: time.monotonic() - server.last_seen < 5, what="the pong")
        receiving.cancel()
        client_reading.cancel()

    async def test_close_from_the_peer(self):
        client, server = await self.pair()
        await client.close()
        with self.assertRaises(WebSocketClosed):
            await server.recv()
        self.assertTrue(server.closed and client.closed)
        with self.assertRaises(WebSocketClosed):
            await server.send("too late")
        await client.close()       # a second close is harmless

    async def test_close_is_acknowledged(self):
        reader, writer, server = await self.raw()
        writer.write(frame(OP_CLOSE, struct.pack("!H", 1001)))
        with self.assertRaises(WebSocketClosed):
            await server.recv()
        opcode, _, payload = await read_server_frame(reader)
        self.assertEqual((opcode, payload), (OP_CLOSE, struct.pack("!H", 1001)))

    async def test_dropped_connection_is_a_websocket_error(self):
        client, server = await self.pair()
        client.abort()
        with self.assertRaises(WebSocketClosed):
            await server.recv()

    async def test_reset_while_answering_a_ping_is_not_an_oserror(self):
        _, writer, server = await self.raw()
        writer.write(frame(OP_PING, b"x"))
        await writer.drain()
        server.writer.transport.abort()
        with self.assertRaises(WebSocketClosed):
            await server.recv()


class BadInput(WebSocketTest):
    async def expect_close(self, data, code):
        reader, writer, server = await self.raw()
        writer.write(data)
        with self.assertRaises(WebSocketClosed):
            await server.recv()
        opcode, _, payload = await read_server_frame(reader)
        self.assertEqual((opcode, struct.unpack("!H", payload[:2])[0]), (OP_CLOSE, code))

    async def test_continuation_without_a_start(self):
        await self.expect_close(frame(OP_CONTINUATION, b"lost"), CLOSE_PROTOCOL_ERROR)

    async def test_new_message_inside_a_fragmented_one(self):
        await self.expect_close(frame(OP_TEXT, b"a", fin=False) + frame(OP_TEXT, b"b"), CLOSE_PROTOCOL_ERROR)

    async def test_unknown_opcode(self):
        await self.expect_close(frame(0x5, b"?"), CLOSE_PROTOCOL_ERROR)

    async def test_frame_over_the_limit(self):
        head = bytes([0x80 | OP_TEXT, 0x80 | 127]) + struct.pack("!Q", websocket.MAX_MESSAGE_BYTES + 1)
        await self.expect_close(head, CLOSE_TOO_BIG)

    async def test_fragments_adding_up_over_the_limit(self):
        with mock.patch.object(websocket, "MAX_MESSAGE_BYTES", 1000):
            await self.expect_close(frame(OP_TEXT, b"x" * 600, fin=False) + frame(OP_CONTINUATION, b"x" * 600),
                                    CLOSE_TOO_BIG)

    async def test_invalid_utf8_does_not_raise(self):
        _, writer, server = await self.raw()
        writer.write(frame(OP_TEXT, b"ok \xff\xfe"))
        self.assertTrue((await server.recv()).startswith("ok "))


class Handshake(unittest.IsolatedAsyncioTestCase):
    def test_accept_key_from_the_rfc(self):
        self.assertEqual(accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")

    async def serve(self, response):
        async def handler(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(response)
            await writer.drain()
            writer.close()

        port = free_port()
        server = await asyncio.start_server(handler, "127.0.0.1", port)
        self.addCleanup(server.close)
        return port

    async def test_plain_http_answer_is_refused(self):
        port = await self.serve(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        with self.assertRaises(ConnectionError):
            await connect("127.0.0.1", port)

    async def test_wrong_accept_key_is_refused(self):
        port = await self.serve(b"HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: bogus\r\n\r\n")
        with self.assertRaises(ConnectionError):
            await connect("127.0.0.1", port)

    async def test_nobody_listening(self):
        with self.assertRaises(OSError):
            await connect("127.0.0.1", free_port(), timeout=1)


if __name__ == "__main__":
    unittest.main()
