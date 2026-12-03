"""Adding and removing nodes while the cluster is running."""

import asyncio
import logging

from ..config import node_url
from .messages import JOIN_REQUEST, MAX_HOPS

logger = logging.getLogger("synboard.node")


class MembershipService:
    def __init__(self, node_id, info, raft, transport, join_addresses, timing):
        self.node_id = node_id
        self.info = info
        self.raft = raft
        self.transport = transport
        self.join_addresses = list(join_addresses)
        self.timing = timing
        self.admitted = False       # set once the cluster has had us as a member
        self._log_length_at_start = raft.log.last_index

    def _in_cluster(self):
        # in the configuration with our current address, and a leader is talking to us.
        # Our own log is not enough: we may have been removed while we were down.
        return self.raft.members.get(self.node_id) == self.info and self.raft.leader_id is not None

    def on_membership_change(self, members):
        if self._in_cluster():
            self.admitted = True

    def on_config_committed(self, index, members):
        # A node that is still catching up can receive "added" and "removed
        # again" in one batch and never see itself in the member list. What
        # was already on disk at start does not count: that may be out of date.
        if index > self._log_length_at_start and members.get(self.node_id) == self.info:
            self.admitted = True

    async def join_loop(self):
        """Started with --join: ask to be let in until it has happened once."""
        if not self.join_addresses:
            return
        asked = False
        while not (self.admitted or self._in_cluster()):
            if not asked:
                logger.info("asking %s to add this node to the cluster",
                            ", ".join(f"{host}:{port}" for host, port in self.join_addresses))
                asked = True
            request = {"type": JOIN_REQUEST, "node_id": self.node_id, "info": self.info, "hops": 0}
            for address in self.join_addresses:
                self.transport.send_to_address(address, request)
            if self.raft.leader_id:
                self.transport.send(self.raft.leader_id, request)
            await asyncio.sleep(self.timing.join_retry)
        # from here on a removal sticks: we do not ask again until restarted
        self.admitted = True
        if asked:
            logger.info("joined the cluster: members are now %s", sorted(self.raft.members))

    def on_join_request(self, message):
        node_id, info = message.get("node_id"), _clean_info(message.get("info"))
        if not isinstance(node_id, str) or not node_id or info is None:
            logger.warning("ignoring malformed join request from %s", message.get("src"))
            return
        self.transport.learn_address(node_id, (info["host"], info["peer_port"]))
        hops, leader = message.get("hops", 0), self.raft.leader_id
        if self.raft.is_leader():
            if self.raft.members.get(node_id) == info:
                return      # already in, the request was a retry
            _, result = self.raft.propose_membership(dict(self.raft.members, **{node_id: info}))
            logger.info("join request from %s: %s", node_id, result)
        elif leader and leader != self.node_id and hops < MAX_HOPS:
            self.transport.send(leader, dict(message, hops=hops + 1))

    def remove(self, node_id):
        """Returns (ok, answer for the HTTP caller)."""
        if not self.raft.is_leader():
            leader = self.raft.members.get(self.raft.leader_id)
            return False, {"error": "not the leader", "leader": self.raft.leader_id,
                           "leader_url": node_url(leader) if leader else None}
        if node_id == self.node_id:
            return False, {"error": "the leader cannot remove itself"}
        if node_id not in self.raft.members:
            return False, {"error": f"{node_id} is not a member"}
        remaining = {peer: info for peer, info in self.raft.members.items() if peer != node_id}
        ok, result = self.raft.propose_membership(remaining)
        return ok, {"ok": ok, "result": result}


def _clean_info(info):
    try:
        clean = {"host": info["host"], "peer_port": int(info["peer_port"]), "http_port": int(info["http_port"])}
    except (KeyError, TypeError, ValueError):
        return None
    ports_ok = all(0 < clean[key] < 65536 for key in ("peer_port", "http_port"))
    return clean if isinstance(clean["host"], str) and clean["host"] and ports_ok else None
