"""Minimal HTTP/1.1 server (standard library only).

Routes:
    GET  /                       whiteboard web app (static/index.html)
    GET  /dashboard              cluster dashboard (static/dashboard.html)
    GET  /static/<file>          static assets
    GET  /ws                     WebSocket upgrade -> browser session (node.handle_client)
    GET  /api/status             this node's full status (role, term, log, peers, metrics)
    GET  /api/cluster            members and their HTTP URLs (used for client failover)
    GET  /api/board?board=<id>   current objects of a board on this replica
    POST /api/cluster/remove?node=<id>   ask the leader to remove a node from the cluster

All API responses carry ``Access-Control-Allow-Origin: *`` so that the dashboard
served by one node can poll every other node.
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Optional
from urllib.parse import parse_qs, unquote, urlsplit

from .websocket import STREAM_LIMIT, WebSocket, handshake_response

if TYPE_CHECKING:
    from .node import SynBoardNode

PAGE_ROUTES = {"/": "index.html", "/index.html": "index.html",
               "/dashboard": "dashboard.html", "/dashboard.html": "dashboard.html"}
CONTENT_TYPES = {".html": "text/html; charset=utf-8", ".js": "application/javascript; charset=utf-8",
                 ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml",
                 ".json": "application/json", ".png": "image/png", ".ico": "image/x-icon"}
REASONS = {101: "Switching Protocols", 200: "OK", 204: "No Content", 400: "Bad Request",
           404: "Not Found", 405: "Method Not Allowed", 409: "Conflict", 500: "Internal Server Error"}
MAX_BODY = 1024 * 1024


class HttpServer:
    def __init__(self, node: "SynBoardNode", static_dir: Path) -> None:
        self.node = node
        self.static_dir = static_dir.resolve()
        self.log = logging.getLogger("synboard.http")
        self._server: Optional[asyncio.AbstractServer] = None

    async def start(self, host: str, port: int) -> None:
        self._server = await asyncio.start_server(self._handle_connection, host, port,
                                                  limit=STREAM_LIMIT)
        self.log.info("HTTP/WebSocket server listening on %s:%d", host, port)

    async def _handle_connection(self, reader: asyncio.StreamReader,
                                 writer: asyncio.StreamWriter) -> None:
        try:
            request = await asyncio.wait_for(self._read_request(reader), timeout=10)
            if request is None:
                return
            method, path, query, headers = request[:4]

            if path == "/ws":
                key = headers.get("sec-websocket-key")
                if headers.get("upgrade", "").lower() != "websocket" or not key:
                    await self._respond(writer, 400, b"expected a WebSocket upgrade", "text/plain")
                    return
                writer.write(handshake_response(key))
                await writer.drain()
                await self.node.handle_client(WebSocket(reader, writer))
                return

            await self._route(method, path, query, writer)
        except (asyncio.TimeoutError, ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception:
            self.log.exception("error while serving HTTP request")
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def _read_request(self, reader: asyncio.StreamReader):
        request_line = await reader.readline()
        parts = request_line.decode("latin-1").strip().split()
        if len(parts) != 3:
            return None
        method, target, _version = parts
        headers = {}
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b"\n", b""):
                break
            name, _, value = line.decode("latin-1").partition(":")
            headers[name.strip().lower()] = value.strip()
        length = int(headers.get("content-length") or 0)
        body = await reader.readexactly(min(length, MAX_BODY)) if length else b""
        url = urlsplit(target)
        return method.upper(), unquote(url.path), parse_qs(url.query), headers, body

    async def _route(self, method: str, path: str, query: dict,
                     writer: asyncio.StreamWriter) -> None:
        if method == "OPTIONS":
            await self._respond(writer, 204, b"", "text/plain")
        elif path == "/api/status":
            await self._json(writer, self.node.status())
        elif path == "/api/cluster":
            await self._json(writer, self.node.cluster_info())
        elif path == "/api/board":
            board_id = query.get("board", ["main"])[0]
            await self._json(writer, self.node.board_snapshot(board_id))
        elif path == "/api/cluster/remove":
            if method != "POST":
                await self._json(writer, {"error": "use POST"}, 405)
                return
            node_id = query.get("node", [""])[0]
            ok, result = self.node.remove_member(node_id)
            await self._json(writer, result, 200 if ok else 409)
        elif method == "GET":
            await self._static(writer, path)
        else:
            await self._respond(writer, 405, b"method not allowed", "text/plain")

    async def _static(self, writer: asyncio.StreamWriter, path: str) -> None:
        if path in PAGE_ROUTES:
            relative = PAGE_ROUTES[path]
        elif path.startswith("/static/"):
            relative = path[len("/static/"):]
        else:
            await self._respond(writer, 404, b"not found", "text/plain")
            return
        file_path = (self.static_dir / relative).resolve()
        # Refuse path traversal outside the static directory.
        if self.static_dir not in file_path.parents or not file_path.is_file():
            await self._respond(writer, 404, b"not found", "text/plain")
            return
        content_type = CONTENT_TYPES.get(file_path.suffix, "application/octet-stream")
        await self._respond(writer, 200, file_path.read_bytes(), content_type)

    async def _json(self, writer: asyncio.StreamWriter, data, status: int = 200) -> None:
        body = json.dumps(data, indent=1).encode("utf-8")
        await self._respond(writer, status, body, "application/json")

    async def _respond(self, writer: asyncio.StreamWriter, status: int, body: bytes,
                       content_type: str) -> None:
        head = (
            f"HTTP/1.1 {status} {REASONS.get(status, 'OK')}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Cache-Control: no-store\r\n"
            "Access-Control-Allow-Origin: *\r\n"
            "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
            "Connection: close\r\n\r\n"
        ).encode("latin-1")
        writer.write(head + body)
        await writer.drain()
