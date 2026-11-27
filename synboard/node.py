"""SynBoard server node - entry point.

    python3 -m synboard.node --id n1 --config config/cluster.local.json

One node = one process on one machine/VM, consisting of:

    browsers ──WebSocket──► HttpServer ──► SynBoardNode ◄──► RaftNode ◄──TCP──► other nodes
                                               │                 │
                                               └── BoardStateMachine ◄── committed log entries

Data flows (see README for the full protocol):

1. Whiteboard operation (strong consistency, via consensus)
   browser --op--> any node --ClientRequest--> leader --AppendEntries--> majority
   -> committed -> every node applies it in log order -> every node pushes
   ``applied`` to its own browsers -> origin node sends ``ack`` to the author.

2. Presence & cursors (eventual / best-effort, NOT via consensus)
   Every node gossips its local users to all peers once per second (``Presence``);
   cursor positions are relayed immediately (``Cursor``). Losing one is harmless,
   so paying for consensus here would only add latency. Presence messages double
   as a failure detector visible in the UI.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import statistics
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Dict, Optional, Tuple

from .api.http_routes import register_routes
from .api.http_server import HttpServer
from .api.websocket import WebSocket, WebSocketClosed
from .api.ws_session import ClientSession
from .logging_setup import setup_logging
from .raft import ENTRY_COMMAND, ENTRY_CONFIG, LEADER, MESSAGE_TYPES as RAFT_MESSAGE_TYPES, RaftNode, RaftStorage
from .board import BoardStateMachine, validate_op
from .transport import PeerTransport

# Node-level (non-Raft) peer messages
MSG_CLIENT_REQUEST = "ClientRequest"  # follower -> leader: please append this op
MSG_JOIN_REQUEST = "JoinRequest"      # new node -> any node (forwarded to leader)
MSG_PRESENCE = "Presence"             # node -> all: my connected users (1 Hz)
MSG_CURSOR = "Cursor"                 # node -> all: a user's cursor moved

PRESENCE_INTERVAL = 1.0
PRESENCE_TTL = 3.5          # a peer silent for this long is reported as suspected down
OP_RETRY_INTERVAL = 1.0     # re-forward an uncommitted op after this long
OP_TIMEOUT = 30.0           # give up on an op after this long (client is told)
JOIN_RETRY_INTERVAL = 2.0

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class SynBoardNode:
    def __init__(self, node_id: str, my_info: dict, bootstrap_members: Dict[str, dict],
                 bind_host: str, data_dir: str, join_addr: Optional[Tuple[str, int]]) -> None:
        self.node_id = node_id
        self.my_info = my_info  # {"host", "peer_port", "http_port"}
        self.bind_host = bind_host
        self.join_addr = join_addr
        self.log = logging.getLogger("synboard.node")
        self.started_at = time.time()

        self.clients: set = set()
        self.pending_ops: Dict[str, dict] = {}       # op_id -> {command, session, created, sent_at}
        self.peer_presence: Dict[str, dict] = {}     # node id -> {"time", "users"}
        self.ack_latencies_ms: deque = deque(maxlen=1000)
        self.apply_times: deque = deque(maxlen=20000)

        self.joined = False     # set once this node has been part of the configuration
        self.state = BoardStateMachine()
        self.transport = PeerTransport(node_id, bind_host, int(my_info["peer_port"]),
                                       (my_info["host"], int(my_info["peer_port"])),
                                       self.on_peer_message)
        self.raft = RaftNode(node_id, self.transport, RaftStorage(data_dir), bootstrap_members,
                             on_apply=self.on_entry_applied,
                             on_membership_change=self.on_membership_change,
                             is_duplicate=self.state.has_applied)
        self.http = HttpServer(PROJECT_ROOT / "static")
        self.http.websocket_handler = self.handle_client
        register_routes(self.http, self)
        self.joined = node_id in self.raft.members

    # ================================================================== lifecycle
    async def run(self) -> None:
        await self.transport.start()
        await self.http.start(self.bind_host, int(self.my_info["http_port"]))
        self.log.info("node %s ready: open http://%s:%s/ (dashboard: /dashboard)",
                      self.node_id, self.my_info["host"], self.my_info["http_port"])
        await asyncio.gather(self.raft.run(), self._presence_loop(),
                             self._retry_loop(), self._join_loop())

    # ================================================================== browsers
    async def handle_client(self, ws: WebSocket) -> None:
        session = ClientSession(ws, uuid.uuid4().hex[:8])
        self.log.info("browser session %s connected from %s", session.session_id, ws.remote_address)
        try:
            while True:
                text = await ws.recv()
                try:
                    message = json.loads(text)
                except ValueError:
                    continue
                self._on_client_message(session, message)
        except (WebSocketClosed, ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self.clients.discard(session)
            session.close()
            self.log.info("browser session %s (%s) disconnected", session.session_id, session.name)

    def _on_client_message(self, session: ClientSession, message: dict) -> None:
        kind = message.get("t")
        if kind == "hello":
            session.board = str(message.get("board") or "main")[:64]
            session.user_id = str(message.get("user") or session.session_id)[:64]
            session.name = str(message.get("name") or "anonymous")[:40]
            session.color = str(message.get("color") or "#888888")[:16]
            self.clients.add(session)
            # Snapshot + all later "applied" events are produced on the same event loop,
            # so the browser sees a gap-free sequence of states starting at `index`.
            session.send({"t": "welcome", "node": self.node_id, "board": session.board,
                          "index": self.raft.last_applied,
                          "objects": self.state.snapshot(session.board),
                          "cluster": self.cluster_info()})
            self.log.info("user '%s' joined board '%s' (session %s)",
                          session.name, session.board, session.session_id)
        elif session.board is None:
            return  # must say hello first
        elif kind == "op":
            self._submit_client_op(session, message.get("op"))
        elif kind == "cursor":
            cursor = {"t": "cursor", "user": session.user_id, "name": session.name,
                      "color": session.color, "board": session.board, "node": self.node_id,
                      "x": message.get("x"), "y": message.get("y")}
            self._deliver_cursor(cursor, exclude=session)
            for peer in self.raft.members:
                if peer != self.node_id:
                    self.transport.send(peer, {"type": MSG_CURSOR, "cursor": cursor})
        elif kind == "ping":
            session.send({"t": "pong", "ts": message.get("ts")})

    def _deliver_cursor(self, cursor: dict, exclude: Optional[ClientSession] = None) -> None:
        for client in list(self.clients):
            if client is not exclude and client.board == cursor["board"]:
                client.send(cursor)

    # ================================================================== operations
    def _submit_client_op(self, session: ClientSession, op) -> None:
        error = validate_op(op)
        op_id = op.get("op_id") if isinstance(op, dict) else None
        if error or not isinstance(op_id, str):
            session.send({"t": "nack", "op_id": op_id, "reason": error or "missing op_id"})
            return
        if self.state.has_applied(op_id):
            # Re-sent after a failover but already committed: acknowledge again.
            session.send({"t": "ack", "op_id": op_id, "index": None, "latency_ms": None})
            return
        if op_id in self.pending_ops:
            self.pending_ops[op_id]["session"] = session
            return
        command = dict(op)
        command["board"] = session.board
        command["user"] = session.user_id
        self.pending_ops[op_id] = {"command": command, "session": session,
                                   "created": time.monotonic(), "sent_at": 0.0}
        self._forward_to_leader(op_id)

    def _forward_to_leader(self, op_id: str) -> None:
        pending = self.pending_ops[op_id]
        pending["sent_at"] = time.monotonic()
        if self.raft.role == LEADER:
            self.raft.propose_command(pending["command"])
        elif self.raft.leader_id and self.raft.leader_id != self.node_id:
            self.transport.send(self.raft.leader_id,
                                {"type": MSG_CLIENT_REQUEST, "command": pending["command"], "hops": 0})
        # else: no leader known (election in progress) - the retry loop tries again

    async def _retry_loop(self) -> None:
        """Re-forward operations that were not committed in time (e.g. leader crashed)."""
        while True:
            await asyncio.sleep(0.25)
            now = time.monotonic()
            for op_id, pending in list(self.pending_ops.items()):
                if now - pending["created"] > OP_TIMEOUT:
                    del self.pending_ops[op_id]
                    pending["session"].send({"t": "nack", "op_id": op_id,
                                             "reason": "timed out: no majority available"})
                    self.log.warning("op %s timed out waiting for commit", op_id)
                elif now - pending["sent_at"] > OP_RETRY_INTERVAL:
                    self.log.info("re-forwarding uncommitted op %s (leader=%s)",
                                  op_id, self.raft.leader_id)
                    self._forward_to_leader(op_id)

    def on_entry_applied(self, index: int, entry: dict) -> None:
        """Called by Raft for every committed entry, in log order."""
        if entry["type"] == ENTRY_CONFIG:
            self.log.info("committed membership configuration at index %d: %s",
                          index, sorted(entry["data"]["members"]))
            return
        if entry["type"] != ENTRY_COMMAND:
            return
        command = entry["data"]
        if self.state.apply(index, command):
            self.apply_times.append(time.monotonic())
            self.log.info("applied #%d %-6s board=%s op=%s by %s", index, command["kind"],
                          command["board"], command["op_id"], command.get("user"))
            event = {"t": "applied", "index": index, "op": command}
            for client in list(self.clients):
                if client.board == command["board"]:
                    client.send(event)
        pending = self.pending_ops.pop(command.get("op_id"), None)
        if pending:
            latency_ms = (time.monotonic() - pending["created"]) * 1000
            self.ack_latencies_ms.append(latency_ms)
            pending["session"].send({"t": "ack", "op_id": command["op_id"], "index": index,
                                     "latency_ms": round(latency_ms, 1)})

    def on_membership_change(self, members: Dict[str, dict]) -> None:
        if self.node_id in members:
            self.joined = True
        info = self.cluster_info()
        for client in list(self.clients):
            client.send({"t": "cluster", "cluster": info})

    # ================================================================== peers
    def on_peer_message(self, message: dict) -> None:
        mtype = message.get("type")
        if mtype in RAFT_MESSAGE_TYPES:
            self.raft.handle_message(message)
        elif mtype == MSG_CLIENT_REQUEST:
            self._on_forwarded_request(message)
        elif mtype == MSG_PRESENCE:
            src = message["src"]
            if src not in self.peer_presence:
                self.log.info("node %s is alive (presence received, role=%s)", src, message.get("role"))
            self.peer_presence[src] = {"time": time.monotonic(), "users": message.get("users", []),
                                       "role": message.get("role")}
        elif mtype == MSG_CURSOR:
            self._deliver_cursor(message["cursor"])
        elif mtype == MSG_JOIN_REQUEST:
            self._on_join_request(message)

    def _on_forwarded_request(self, message: dict) -> None:
        command = message["command"]
        if self.raft.role == LEADER:
            self.raft.propose_command(command)
        elif (self.raft.leader_id and self.raft.leader_id != self.node_id
              and message.get("hops", 0) < 2):
            self.transport.send(self.raft.leader_id, dict(message, hops=message.get("hops", 0) + 1))

    async def _presence_loop(self) -> None:
        while True:
            await asyncio.sleep(PRESENCE_INTERVAL)
            local_users = [dict(c.describe(), board=c.board) for c in self.clients]
            announcement = {"type": MSG_PRESENCE, "users": local_users,
                            "role": self.raft.role, "term": self.raft.current_term}
            for peer in self.raft.members:
                if peer != self.node_id:
                    self.transport.send(peer, announcement)

            now = time.monotonic()
            for peer, info in list(self.peer_presence.items()):
                if now - info["time"] > PRESENCE_TTL:
                    del self.peer_presence[peer]
                    self.log.warning("no presence from node %s for %.1fs - suspected DOWN",
                                     peer, PRESENCE_TTL)

            users_by_board: Dict[str, list] = {}
            for user in local_users:
                users_by_board.setdefault(user["board"], []).append(dict(user, node=self.node_id))
            for peer, info in self.peer_presence.items():
                for user in info["users"]:
                    users_by_board.setdefault(user.get("board"), []).append(dict(user, node=peer))

            status = self.short_status()
            for client in list(self.clients):
                client.send({"t": "presence", "users": users_by_board.get(client.board, [])})
                client.send(dict(status, t="status"))

    # ================================================================== membership
    async def _join_loop(self) -> None:
        """A node that is not in the configuration asks the cluster to add it."""
        if self.joined or self.join_addr is None:
            return
        self.log.info("not a cluster member yet - asking %s:%d to join", *self.join_addr)
        # stop asking once we have been let in, even if we are removed again later
        while not self.joined:
            request = {"type": MSG_JOIN_REQUEST, "node_id": self.node_id, "info": self.my_info, "hops": 0}
            self.transport.send_to_address(self.join_addr, request)
            if self.raft.leader_id:
                self.transport.send(self.raft.leader_id, request)
            await asyncio.sleep(JOIN_RETRY_INTERVAL)
        self.log.info("joined the cluster: members are now %s", sorted(self.raft.members))

    def _on_join_request(self, message: dict) -> None:
        node_id, info = message["node_id"], message["info"]
        self.transport.learn_address(node_id, (info["host"], int(info["peer_port"])))
        if self.raft.role == LEADER:
            if self.raft.members.get(node_id) == info:
                return
            new_members = dict(self.raft.members)
            new_members[node_id] = info
            ok, result = self.raft.propose_membership(new_members)
            self.log.info("join request from %s: %s", node_id, result)
        elif self.raft.leader_id and self.raft.leader_id != self.node_id and message.get("hops", 0) < 2:
            self.transport.send(self.raft.leader_id, dict(message, hops=message.get("hops", 0) + 1))

    def remove_member(self, node_id: str) -> Tuple[bool, dict]:
        if self.raft.role != LEADER:
            return False, {"error": "not the leader", "leader": self.raft.leader_id,
                           "leader_url": self._url_of(self.raft.leader_id)}
        if node_id == self.node_id:
            return False, {"error": "the leader cannot remove itself"}
        if node_id not in self.raft.members:
            return False, {"error": f"{node_id} is not a member"}
        new_members = {k: v for k, v in self.raft.members.items() if k != node_id}
        ok, result = self.raft.propose_membership(new_members)
        return ok, {"ok": ok, "result": result}

    # ================================================================== status
    def _url_of(self, node_id: Optional[str]) -> Optional[str]:
        info = self.raft.members.get(node_id) if node_id else None
        return f"http://{info['host']}:{info['http_port']}" if info else None

    def cluster_info(self) -> dict:
        members = dict(self.raft.members)
        members.setdefault(self.node_id, self.my_info)
        return {"nodes": [{"id": nid, "url": f"http://{i['host']}:{i['http_port']}"}
                          for nid, i in sorted(members.items())],
                "leader": self.raft.leader_id}

    def short_status(self) -> dict:
        latencies = list(self.ack_latencies_ms)[-50:]
        return {"node": self.node_id, "role": self.raft.role, "term": self.raft.current_term,
                "leader": self.raft.leader_id, "commit_index": self.raft.commit_index,
                "last_applied": self.raft.last_applied, "digest": self.state.digest[:12],
                "members": sorted(self.raft.members),
                "alive_peers": sorted(self.peer_presence),
                "avg_latency_ms": round(statistics.mean(latencies), 1) if latencies else None}

    def status(self) -> dict:
        now = time.monotonic()
        latencies = sorted(self.ack_latencies_ms)

        def percentile(p: float):
            return round(latencies[min(len(latencies) - 1, int(p * len(latencies)))], 1) if latencies else None

        recent = [t for t in self.apply_times if now - t <= 10.0]
        status = {"node": self.node_id, "url": self._url_of(self.node_id) or
                  f"http://{self.my_info['host']}:{self.my_info['http_port']}",
                  "uptime_s": round(time.time() - self.started_at, 1)}
        status.update(self.raft.status())
        status.update({
            "digest": self.state.digest[:12],
            "boards": self.state.summary(),
            "clients": len(self.clients),
            "pending_ops": len(self.pending_ops),
            "alive_peers": sorted(self.peer_presence),
            "peers": self.transport.peer_status(),
            "metrics": {"applied_ops_total": self.state.applied_ops,
                        "throughput_ops_per_s_10s": round(len(recent) / 10.0, 2),
                        "ack_latency_ms_p50": percentile(0.50),
                        "ack_latency_ms_p95": percentile(0.95),
                        "ack_latency_samples": len(latencies),
                        "peer_messages_sent": self.transport.messages_sent,
                        "peer_messages_received": self.transport.messages_received},
        })
        return status

    def board_snapshot(self, board_id: str) -> dict:
        return {"node": self.node_id, "board": board_id, "index": self.raft.last_applied,
                "digest": self.state.digest[:12], "objects": self.state.snapshot(board_id)}


# ====================================================================== CLI
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run one SynBoard server node.")
    parser.add_argument("--id", required=True, help="unique node id, e.g. n1")
    parser.add_argument("--config", help="cluster JSON with the initial (bootstrap) members")
    parser.add_argument("--host", help="IP address other nodes/browsers use to reach this node")
    parser.add_argument("--peer-port", type=int, help="TCP port for node-to-node messages")
    parser.add_argument("--http-port", type=int, help="HTTP/WebSocket port for browsers")
    parser.add_argument("--bind", default="0.0.0.0", help="interface to listen on")
    parser.add_argument("--join", help="host:peer_port of any existing member (for new nodes)")
    parser.add_argument("--data-dir", help="where Raft state and node.log are stored")
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args()


async def amain(args: argparse.Namespace) -> None:
    initial_members: Dict[str, dict] = {}
    if args.config:
        with open(args.config, encoding="utf-8") as fh:
            initial_members = json.load(fh)["nodes"]

    if args.id in initial_members:
        # Part of the initial cluster: every initial node starts with the same config.
        my_info = dict(initial_members[args.id])
        bootstrap = initial_members
    else:
        # A new node that joins a running cluster: it starts with an empty configuration.
        if not (args.host and args.peer_port and args.http_port and args.join):
            raise SystemExit("a node not listed in --config needs --host, --peer-port, "
                             "--http-port and --join")
        my_info = {}
        bootstrap = {}
    if args.host:
        my_info["host"] = args.host
    if args.peer_port:
        my_info["peer_port"] = args.peer_port
    if args.http_port:
        my_info["http_port"] = args.http_port

    join_addr = None
    if args.join:
        host, _, port = args.join.rpartition(":")
        join_addr = (host, int(port))

    data_dir = args.data_dir or str(PROJECT_ROOT / "data" / args.id)
    logger = setup_logging(args.id, data_dir, args.log_level)
    logger.info("starting SynBoard node %s (pid %d) with data dir %s", args.id, os.getpid(), data_dir)

    node = SynBoardNode(args.id, my_info, bootstrap, args.bind, data_dir, join_addr)
    await node.run()


def main() -> None:
    args = parse_args()
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        logging.getLogger("synboard").info("node stopped")


if __name__ == "__main__":
    main()
