"""A small HTTP/1.1 server: JSON routes, the web page and the WebSocket upgrade.

It serves one request per connection, which is all the whiteboard page and
the dashboard need. Routes are added with route(); see http_routes.py.
"""

import asyncio
import json
import logging
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from .websocket import STREAM_LIMIT, WebSocket, handshake_response

PAGES = {"/": "index.html", "/index.html": "index.html",
         "/dashboard": "dashboard.html", "/dashboard.html": "dashboard.html"}
CONTENT_TYPES = {".html": "text/html; charset=utf-8", ".js": "application/javascript; charset=utf-8",
                 ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml",
                 ".json": "application/json", ".png": "image/png", ".ico": "image/x-icon"}
REASONS = {101: "Switching Protocols", 200: "OK", 204: "No Content", 400: "Bad Request",
           404: "Not Found", 405: "Method Not Allowed", 409: "Conflict", 500: "Internal Server Error"}
MAX_BODY = 1024 * 1024
REQUEST_TIMEOUT = 10

logger = logging.getLogger("synboard.http")


class BadRequest(Exception):
    pass


class Request:
    def __init__(self, method, path, query, headers, body):
        self.method = method
        self.path = path
        self.query = query
        self.headers = headers
        self.body = body

    def param(self, name, default=""):
        return self.query.get(name, [default])[0]


class HttpServer:
    def __init__(self, static_dir):
        self.static_dir = Path(static_dir).resolve()
        self.routes = {}                # path -> handler(request) -> (status, data)
        self.websocket_handler = None   # coroutine taking a WebSocket, serves /ws
        self._server = None
        self._connections = {}          # handler task -> writer

    def route(self, path, handler):
        self.routes[path] = handler

    async def start(self, host, port):
        self._server = await asyncio.start_server(self._serve, host, port, limit=STREAM_LIMIT)
        logger.info("HTTP/WebSocket server listening on %s:%d", host, port)

    async def stop(self):
        if self._server:
            self._server.close()
        for writer in list(self._connections.values()):
            writer.transport.abort()
        tasks = list(self._connections)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _serve(self, reader, writer):
        task = asyncio.current_task()
        self._connections[task] = writer
        try:
            try:
                request = await asyncio.wait_for(self._read_request(reader), REQUEST_TIMEOUT)
            except BadRequest as exc:
                await self._respond(writer, 400, str(exc).encode(), "text/plain")
                return
            if request is None:
                return
            if request.path == "/ws" and self.websocket_handler:
                await self._upgrade(request, reader, writer)
            else:
                await self._dispatch(request, writer)
        except (asyncio.TimeoutError, OSError, asyncio.IncompleteReadError):
            pass    # the client went away, nothing to answer
        except Exception:
            logger.exception("error while serving HTTP request")
        finally:
            self._connections.pop(task, None)
            try:
                writer.close()
            except Exception:
                pass

    async def _read_request(self, reader):
        try:
            request_line = await reader.readline()
            if not request_line:
                return None
            parts = request_line.decode("latin-1").split()
            if len(parts) != 3:
                raise BadRequest("malformed request line")
            method, target, _version = parts

            headers = {}
            while True:
                line = await reader.readline()
                if line in (b"\r\n", b"\n", b""):
                    break
                name, _, value = line.decode("latin-1").partition(":")
                headers[name.strip().lower()] = value.strip()
            length = int(headers.get("content-length") or 0)
        except ValueError:
            # a header line over the stream limit, or a Content-Length that is not a number
            raise BadRequest("malformed request") from None
        if not 0 <= length <= MAX_BODY:
            raise BadRequest("request body too large")
        body = await reader.readexactly(length) if length else b""
        url = urlsplit(target)
        return Request(method.upper(), unquote(url.path), parse_qs(url.query), headers, body)

    async def _upgrade(self, request, reader, writer):
        key = request.headers.get("sec-websocket-key")
        if request.headers.get("upgrade", "").lower() != "websocket" or not key:
            await self._respond(writer, 400, b"expected a WebSocket upgrade", "text/plain")
            return
        writer.write(handshake_response(key))
        await writer.drain()
        await self.websocket_handler(WebSocket(reader, writer))

    async def _dispatch(self, request, writer):
        if request.method == "OPTIONS":
            await self._respond(writer, 204, b"", "text/plain")
        elif request.path in self.routes:
            try:
                status, data = self.routes[request.path](request)
            except Exception:
                logger.exception("error in handler for %s", request.path)
                status, data = 500, {"error": "internal error"}
            await self._respond(writer, status, json.dumps(data, indent=1).encode(), "application/json")
        elif request.method == "GET":
            await self._static(writer, request.path)
        else:
            await self._respond(writer, 405, b"method not allowed", "text/plain")

    async def _static(self, writer, path):
        if path in PAGES:
            relative = PAGES[path]
        elif path.startswith("/static/"):       # the files in frontend/
            relative = path[len("/static/"):]
        else:
            relative = None
        file_path = self._resolve(relative)
        if file_path is None:
            await self._respond(writer, 404, b"not found", "text/plain")
            return
        content_type = CONTENT_TYPES.get(file_path.suffix, "application/octet-stream")
        await self._respond(writer, 200, file_path.read_bytes(), content_type)

    def _resolve(self, relative):
        """The file for a path inside the frontend folder, or None. Nothing outside it is served."""
        if not relative:
            return None
        try:
            file_path = (self.static_dir / relative).resolve()
        except (OSError, ValueError):       # e.g. a NUL byte in the path
            return None
        if self.static_dir not in file_path.parents or not file_path.is_file():
            return None
        return file_path

    async def _respond(self, writer, status, body, content_type):
        head = (f"HTTP/1.1 {status} {REASONS.get(status, 'OK')}\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Cache-Control: no-store\r\n"
                # the dashboard served by one node polls all the others
                "Access-Control-Allow-Origin: *\r\n"
                "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
                "Connection: close\r\n\r\n").encode("latin-1")
        writer.write(head + body)
        await writer.drain()
