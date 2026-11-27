import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from synboard.api import http_server
from synboard.api.http_server import HttpServer
from synboard.api.websocket import WebSocketClosed, connect

from ..support import eventually, free_port


async def request(port, raw):
    """Sends raw bytes, returns (status, headers, body) of the answer."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(raw)
    await writer.drain()
    data = await asyncio.wait_for(reader.read(), 5)
    writer.close()
    if not data:
        return None, {}, b""
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    headers = dict(line.split(": ", 1) for line in lines[1:])
    return int(lines[0].split()[1]), headers, body


async def get(port, path, method="GET"):
    return await request(port, f"{method} {path} HTTP/1.1\r\nHost: test\r\n\r\n".encode())


class HttpServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.static = Path(tempfile.mkdtemp(prefix="synboard-static-"))
        self.addCleanup(shutil.rmtree, self.static, ignore_errors=True)
        (self.static / "index.html").write_text("<h1>board</h1>")
        (self.static / "dashboard.html").write_text("<h1>cluster</h1>")
        (self.static / "style.css").write_text("body {}")
        (self.static / "js").mkdir()
        (self.static / "js" / "main.js").write_text("export {};")
        (self.static.parent / "secret.txt").write_text("keep out")
        self.addCleanup((self.static.parent / "secret.txt").unlink)

        self.server = HttpServer(self.static)
        self.server.route("/api/echo", lambda req: (200, {"method": req.method, "name": req.param("name", "?"),
                                                           "body": req.body.decode()}))
        self.server.route("/api/conflict", lambda req: (409, {"error": "nope"}))
        self.server.route("/api/broken", lambda req: 1 / 0)
        self.port = free_port()
        await self.server.start("127.0.0.1", self.port)
        self.addAsyncCleanup(self.server.stop)


class StaticFiles(HttpServerTest):
    async def test_pages(self):
        for path, text in (("/", "board"), ("/index.html", "board"), ("/dashboard", "cluster"),
                           ("/dashboard.html", "cluster")):
            status, headers, body = await get(self.port, path)
            self.assertEqual((status, headers["Content-Type"]), (200, "text/html; charset=utf-8"), path)
            self.assertIn(text.encode(), body)

    async def test_assets_and_content_types(self):
        status, headers, body = await get(self.port, "/static/style.css")
        self.assertEqual((status, headers["Content-Type"], body), (200, "text/css; charset=utf-8", b"body {}"))
        status, headers, _ = await get(self.port, "/static/js/main.js")
        self.assertEqual((status, headers["Content-Type"]), (200, "application/javascript; charset=utf-8"))

    async def test_common_headers(self):
        _, headers, body = await get(self.port, "/")
        self.assertEqual(headers["Content-Length"], str(len(body)))
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertEqual(headers["Access-Control-Allow-Origin"], "*")
        self.assertEqual(headers["Connection"], "close")

    async def test_unknown_paths(self):
        for path in ("/nope", "/static/missing.js", "/static/", "/static/js", "/api/unknown"):
            self.assertEqual((await get(self.port, path))[0], 404, path)

    async def test_nothing_outside_the_static_folder(self):
        for path in ("/static/../secret.txt", "/static/%2e%2e/secret.txt", "/static/js/../../secret.txt",
                     "/static//etc/passwd", "/static/%00", "/../secret.txt"):
            status, _, body = await get(self.port, path)
            self.assertEqual(status, 404, path)
            self.assertNotIn(b"keep out", body)

    async def test_only_get_for_files(self):
        self.assertEqual((await get(self.port, "/", "POST"))[0], 405)
        self.assertEqual((await get(self.port, "/static/style.css", "DELETE"))[0], 405)


class Routes(HttpServerTest):
    async def test_json_route(self):
        status, headers, body = await get(self.port, "/api/echo?name=n%201&x=2")
        self.assertEqual((status, headers["Content-Type"]), (200, "application/json"))
        self.assertEqual(json.loads(body), {"method": "GET", "name": "n 1", "body": ""})

    async def test_post_with_body(self):
        raw = b"POST /api/echo HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello"
        status, _, body = await request(self.port, raw)
        self.assertEqual((status, json.loads(body)["body"], json.loads(body)["method"]), (200, "hello", "POST"))

    async def test_status_code_from_the_handler(self):
        status, _, body = await get(self.port, "/api/conflict")
        self.assertEqual((status, json.loads(body)), (409, {"error": "nope"}))

    async def test_handler_error_is_a_500(self):
        status, _, body = await get(self.port, "/api/broken")
        self.assertEqual((status, json.loads(body)), (500, {"error": "internal error"}))
        self.assertEqual((await get(self.port, "/api/echo"))[0], 200, "the server keeps going")

    async def test_options_for_cross_origin_callers(self):
        status, headers, body = await get(self.port, "/api/echo", "OPTIONS")
        self.assertEqual((status, body), (204, b""))
        self.assertIn("POST", headers["Access-Control-Allow-Methods"])


class BadRequests(HttpServerTest):
    async def test_malformed_requests(self):
        for raw in (b"garbage\r\n\r\n",
                    b"GET / HTTP/1.1\r\nContent-Length: banana\r\n\r\n",
                    b"GET / HTTP/1.1\r\nContent-Length: -5\r\n\r\n",
                    b"POST /api/echo HTTP/1.1\r\nContent-Length: 99999999\r\n\r\n"):
            self.assertEqual((await request(self.port, raw))[0], 400, raw)

    async def test_connect_and_say_nothing(self):
        with mock.patch.object(http_server, "REQUEST_TIMEOUT", 0.2):
            reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
            self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"", "dropped without an answer")
            writer.close()

    async def test_client_that_hangs_up_mid_request(self):
        _, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(b"POST /api/echo HTTP/1.1\r\nContent-Length: 50\r\n\r\nshort")
        await writer.drain()
        writer.close()
        self.assertEqual((await get(self.port, "/api/echo"))[0], 200)


class WebSocketUpgrade(HttpServerTest):
    async def test_upgrade_reaches_the_handler(self):
        received = []

        async def handler(ws):
            try:
                while True:
                    text = await ws.recv()
                    received.append(text)
                    await ws.send(text.upper())
            except WebSocketClosed:
                received.append("closed")

        self.server.websocket_handler = handler
        ws = await connect("127.0.0.1", self.port)
        await ws.send("hello")
        self.assertEqual(await ws.recv(), "HELLO")
        await ws.close()
        await eventually(lambda: received == ["hello", "closed"])

    async def test_plain_request_to_the_websocket_path(self):
        async def handler(ws):
            raise AssertionError("must not be called")

        self.server.websocket_handler = handler
        status, _, body = await get(self.port, "/ws")
        self.assertEqual((status, body), (400, b"expected a WebSocket upgrade"))

    async def test_stop_disconnects_open_sockets(self):
        async def handler(ws):
            with self.assertRaises(WebSocketClosed):
                await ws.recv()

        self.server.websocket_handler = handler
        ws = await connect("127.0.0.1", self.port)
        await eventually(lambda: self.server._connections)
        await self.server.stop()
        with self.assertRaises(WebSocketClosed):
            await ws.recv()
        ws.abort()
        self.assertEqual(self.server._connections, {})
        with self.assertRaises(OSError):
            await asyncio.open_connection("127.0.0.1", self.port)


if __name__ == "__main__":
    unittest.main()
