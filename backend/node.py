"""A SynBoard server node.

    python3 -m backend.node --id n1 --config config/cluster.local.json

This file only builds the node out of its parts and starts them:

    browsers <-> api <-> services <-> raft <-> transport <-> other nodes
                             |          |
                             +-- board -+     (the replicated whiteboard)
"""

import asyncio
import logging
import os
import signal
import sys

from .api.http_routes import register_routes
from .api.http_server import HttpServer
from .api.ws_handlers import BrowserGateway
from .api.ws_session import Sessions
from .board import BoardStateMachine
from .config import load_config, parse_args
from .logging_setup import setup_logging
from .raft import ENTRY_CONFIG, MESSAGE_TYPES as RAFT_MESSAGES, CorruptState, RaftNode, RaftStorage
from .services import messages
from .services.membership import MembershipService
from .services.operations import OperationService
from .services.presence import PresenceService
from .services.status import StatusService
from .transport import PeerTransport

logger = logging.getLogger("synboard.node")


class SynBoardNode:
    def __init__(self, config):
        self.config = config
        self.node_id = node_id = config.node_id
        info, timing = config.info, config.timing

        self.board = BoardStateMachine()
        self.sessions = Sessions()
        self.transport = PeerTransport(node_id, config.bind_host, int(info["peer_port"]),
                                       (info["host"], int(info["peer_port"])), self._on_peer_message)
        self.storage = RaftStorage(config.data_dir, fsync=config.fsync)
        self.raft = RaftNode(node_id, self.transport, self.storage, config.bootstrap_members,
                             on_apply=self._on_entry_applied,
                             on_membership_change=self._on_membership_change,
                             is_duplicate=self.board.has_applied,
                             heartbeat_interval=timing.heartbeat,
                             election_timeout=timing.election_timeout,
                             addresses=config.known_nodes)

        self.operations = OperationService(node_id, self.raft, self.board, self.transport, self.sessions, timing)
        self.presence = PresenceService(node_id, self.raft, self.transport, self.sessions, timing)
        self.membership = MembershipService(node_id, info, self.raft, self.transport, config.join, timing)
        self.status = StatusService(node_id, info, self.raft, self.board, self.transport,
                                    self.sessions, self.operations, self.presence)
        self.gateway = BrowserGateway(node_id, self.raft, self.board, self.sessions,
                                      self.operations, self.presence, self.status, timing)

        self.http = HttpServer(config.frontend_dir)
        self.http.websocket_handler = self.gateway.handle
        register_routes(self.http, self.status, self.membership)

        self._peer_handlers = {
            messages.CLIENT_REQUEST: self.operations.on_forwarded,
            messages.JOIN_REQUEST: self.membership.on_join_request,
            messages.PRESENCE: self.presence.on_presence,
            messages.CURSOR: self.presence.on_cursor,
        }
        self._tasks = []

    async def start(self):
        info = self.config.info
        await self.transport.start()
        await self.http.start(self.config.bind_host, int(info["http_port"]))
        loop = asyncio.get_running_loop()
        # the five periodic tasks of a node: Raft timer, operation retry,
        # presence, join, client housekeeping. All share one event loop,
        # so no locks are needed.
        self._tasks = [loop.create_task(job) for job in (
            self.raft.run(), self.operations.retry_loop(), self.presence.run(),
            self.membership.join_loop(), self.gateway.housekeeping_loop())]
        logger.info("node %s ready: open http://%s:%s/ (dashboard: /dashboard)",
                    self.node_id, info["host"], info["http_port"])

    async def stop(self):
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.http.stop()
        await self.transport.stop()
        self.storage.close()

    def _on_peer_message(self, message):
        kind = message.get("type")
        if kind in RAFT_MESSAGES:
            self.raft.handle_message(message)
        elif kind in self._peer_handlers:
            self._peer_handlers[kind](message)

    def _on_entry_applied(self, index, entry):
        self.operations.on_entry_applied(index, entry)
        if entry["type"] == ENTRY_CONFIG:
            self.membership.on_config_committed(index, entry["data"]["members"])

    def _on_membership_change(self, members):
        self.membership.on_membership_change(members)
        # browsers keep the member list for failover; a node that was removed
        # sends them a list without itself and they move on
        self.gateway.cluster_changed()


async def run(config):
    node = SynBoardNode(config)
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, stopping.set)
        except NotImplementedError:     # not available on Windows
            pass
    await node.start()
    await stopping.wait()
    logger.info("node %s stopping", config.node_id)
    await node.stop()


def main(argv=None):
    args = parse_args(argv)
    config = load_config(args)
    log = setup_logging(config.node_id, config.data_dir, args.log_level)
    log.info("starting SynBoard node %s (pid %d) with data dir %s", config.node_id, os.getpid(), config.data_dir)
    try:
        asyncio.run(run(config))
    except KeyboardInterrupt:
        pass
    except CorruptState as exc:
        log.error("%s", exc)
        sys.exit(1)
    except OSError as exc:
        # most often: the port is taken because the node is already running
        log.error("cannot start node %s: %s", config.node_id, exc)
        sys.exit(1)
    log.info("node stopped")


if __name__ == "__main__":
    main()
