"""Read-only views of a node for the HTTP API, the dashboard and the browsers."""

import statistics
import time

from ..config import node_url


class StatusService:
    def __init__(self, node_id, info, raft, board, transport, sessions, operations, presence):
        self.node_id = node_id
        self.info = info
        self.raft = raft
        self.board = board
        self.transport = transport
        self.sessions = sessions
        self.operations = operations
        self.presence = presence
        self.started_at = time.time()

    def cluster(self):
        """Members and their URLs. Browsers pick the node to fail over to from this."""
        members = dict(self.raft.members)
        if not members:
            members[self.node_id] = self.info       # still joining: at least list ourselves
        return {"nodes": [{"id": node_id, "url": node_url(info)} for node_id, info in sorted(members.items())],
                "leader": self.raft.leader_id, "node": self.node_id}

    def short(self):
        """The once-a-second status line for the whiteboard sidebar."""
        recent = list(self.operations.ack_latencies_ms)[-50:]
        return {"node": self.node_id, "role": self.raft.role, "term": self.raft.current_term,
                "leader": self.raft.leader_id, "commit_index": self.raft.commit_index,
                "last_applied": self.raft.last_applied, "digest": self.board.digest[:12],
                "members": sorted(self.raft.members), "member": self.node_id in self.raft.members,
                "alive_peers": self.presence.alive_peers(),
                "avg_latency_ms": round(statistics.mean(recent), 1) if recent else None}

    def full(self):
        now = time.monotonic()
        latencies = sorted(self.operations.ack_latencies_ms)

        def percentile(p):
            if not latencies:
                return None
            return round(latencies[min(len(latencies) - 1, int(p * len(latencies)))], 1)

        applied_last_10s = sum(1 for t in self.operations.apply_times if now - t <= 10.0)
        status = {"node": self.node_id, "url": node_url(self.info),
                  "uptime_s": round(time.time() - self.started_at, 1)}
        status.update(self.raft.status())
        status.update({
            "member": self.node_id in self.raft.members,
            "digest": self.board.digest[:12],
            "boards": self.board.summary(),
            "clients": len(self.sessions),
            "pending_ops": len(self.operations.pending),
            "alive_peers": self.presence.alive_peers(),
            "peers": self.transport.peer_status(),
            "metrics": {"applied_ops_total": self.board.applied_ops,
                        "throughput_ops_per_s_10s": round(applied_last_10s / 10.0, 2),
                        "ack_latency_ms_p50": percentile(0.50),
                        "ack_latency_ms_p95": percentile(0.95),
                        "ack_latency_samples": len(latencies),
                        "peer_messages_sent": self.transport.messages_sent,
                        "peer_messages_received": self.transport.messages_received},
        })
        return status

    def board_snapshot(self, board_id):
        board_id = str(board_id)[:64]
        return {"node": self.node_id, "board": board_id, "index": self.raft.last_applied,
                "digest": self.board.digest[:12], "objects": self.board.snapshot(board_id)}
