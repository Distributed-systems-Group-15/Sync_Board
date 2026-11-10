"""Raft consensus (Ongaro & Ousterhout, "In Search of an Understandable Consensus
Algorithm", 2014), implemented with asynchronous one-way messages.

What SynBoard uses Raft for
---------------------------
* **Consensus / leader election** - the nodes agree on one leader per *term*.
  A candidate needs votes from a majority of the current members.
* **Consistency** - every whiteboard operation becomes an entry in a replicated
  log. An entry is *committed* once a majority stores it; committed entries are
  applied in the same order on every node, so all replicas go through exactly the
  same sequence of whiteboard states (state machine replication).
* **Fault tolerance** - with N members the cluster keeps working while a majority
  (floor(N/2)+1) is alive: 3 nodes tolerate 1 failure, 5 nodes tolerate 2.
* **Scaling the cluster** - nodes can be added/removed at runtime using
  single-server membership changes (Raft thesis, section 4.1): the membership is
  itself a log entry and a node always uses the latest configuration in its log.

Message types (see README "Communication protocol"):
    RequestVote          candidate -> all      {term, candidate_id, last_log_index, last_log_term}
    RequestVoteReply     voter -> candidate    {term, vote_granted}
    AppendEntries        leader -> follower    {term, leader_id, prev_log_index, prev_log_term,
                                                entries, leader_commit}   (also the heartbeat)
    AppendEntriesReply   follower -> leader    {term, success, match_index, conflict_index}

Log entry format: {"term": int, "type": "noop" | "command" | "config", "data": ...}
Log indexes are 1-based like in the paper; ``self.log[i - 1]`` is entry ``i``.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Callable, Dict, List, Optional, Tuple

from .storage import RaftStorage
from .transport import PeerTransport

FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"

MSG_REQUEST_VOTE = "RequestVote"
MSG_REQUEST_VOTE_REPLY = "RequestVoteReply"
MSG_APPEND_ENTRIES = "AppendEntries"
MSG_APPEND_ENTRIES_REPLY = "AppendEntriesReply"
RAFT_MESSAGE_TYPES = {MSG_REQUEST_VOTE, MSG_REQUEST_VOTE_REPLY,
                      MSG_APPEND_ENTRIES, MSG_APPEND_ENTRIES_REPLY}

ENTRY_NOOP = "noop"        # appended by every new leader to commit entries of earlier terms
ENTRY_COMMAND = "command"  # a whiteboard operation
ENTRY_CONFIG = "config"    # a new cluster membership {"members": {id: {host, peer_port, http_port}}}

TICK_INTERVAL = 0.05


class RaftNode:
    def __init__(self, node_id: str, transport: PeerTransport, storage: RaftStorage,
                 bootstrap_members: Dict[str, dict],
                 on_apply: Callable[[int, dict], None],
                 on_membership_change: Callable[[Dict[str, dict]], None],
                 is_duplicate: Callable[[str], bool],
                 heartbeat_interval: float = 0.25,
                 election_timeout: Tuple[float, float] = (1.5, 3.0),
                 max_batch: int = 64) -> None:
        self.node_id = node_id
        self.transport = transport
        self.storage = storage
        self.on_apply = on_apply
        self.on_membership_change = on_membership_change
        self.is_duplicate = is_duplicate
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout
        self.max_batch = max_batch
        self.log_ = logging.getLogger("synboard.raft")

        # Persistent state (Figure 2 of the Raft paper)
        self.current_term, self.voted_for, self.log = storage.load()

        # Volatile state
        self.commit_index = 0
        self.last_applied = 0
        self.role = FOLLOWER
        self.leader_id: Optional[str] = None
        self.votes_received: set = set()
        self.last_leader_contact = 0.0
        self.election_deadline = 0.0
        self.last_heartbeat_sent = 0.0
        self.elections_started = 0

        # Leader-only volatile state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        self._inflight_op_ids: set = set()
        self._replication_scheduled = False

        # Cluster membership: latest config entry in the log, else the bootstrap config
        self.bootstrap_members = dict(bootstrap_members)
        self.members: Dict[str, dict] = {}
        self.config_index = 0
        self._recompute_config(notify=False)
        self._reset_election_timer()

        self.log_.info("raft state loaded: term=%d voted_for=%s log_length=%d members=%s",
                       self.current_term, self.voted_for, len(self.log), sorted(self.members))

    # ================================================================== helpers
    @property
    def last_index(self) -> int:
        return len(self.log)

    def term_at(self, index: int) -> int:
        return self.log[index - 1]["term"] if 0 < index <= len(self.log) else 0

    def quorum(self) -> int:
        return len(self.members) // 2 + 1

    def is_leader(self) -> bool:
        return self.role == LEADER

    def _reset_election_timer(self) -> None:
        self.election_deadline = time.monotonic() + random.uniform(*self.election_timeout)

    def _persist_meta(self) -> None:
        self.storage.save_meta(self.current_term, self.voted_for)

    def _heard_from_leader_recently(self) -> bool:
        """True if a leader is known to be alive (used to ignore disruptive vote requests)."""
        if self.role == LEADER:
            return True
        return (self.role == FOLLOWER and self.leader_id is not None and
                time.monotonic() - self.last_leader_contact < self.election_timeout[0])

    # ================================================================== main loop
    async def run(self) -> None:
        while True:
            await asyncio.sleep(TICK_INTERVAL)
            try:
                self._tick()
            except Exception:
                self.log_.exception("error in raft tick")

    def _tick(self) -> None:
        now = time.monotonic()
        if self.role == LEADER:
            if now - self.last_heartbeat_sent >= self.heartbeat_interval:
                self._send_append_entries_to_all()
        elif now >= self.election_deadline:
            if self.node_id in self.members:
                self._start_election()
            else:
                self._reset_election_timer()  # not (yet) a member: never start elections

    # ================================================================== role changes
    def _become_follower(self, term: int) -> None:
        if term > self.current_term:
            self.log_.info("term %d -> %d (saw higher term)", self.current_term, term)
            self.current_term = term
            self.voted_for = None
            self._persist_meta()
        if self.role != FOLLOWER:
            self.log_.info("stepping down: %s -> follower (term %d)", self.role, self.current_term)
            self.role = FOLLOWER
            self._inflight_op_ids.clear()
        if self.leader_id == self.node_id:
            self.leader_id = None

    def _set_leader(self, leader_id: Optional[str]) -> None:
        if leader_id != self.leader_id:
            self.leader_id = leader_id
            if leader_id is not None:
                self.log_.info("leader for term %d is %s", self.current_term, leader_id)

    def _start_election(self) -> None:
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self._persist_meta()
        self.votes_received = {self.node_id}
        self.leader_id = None
        self.elections_started += 1
        self._reset_election_timer()
        self.log_.info("election timeout -> candidate for term %d, requesting votes from %s",
                       self.current_term, sorted(p for p in self.members if p != self.node_id))
        if len(self.votes_received) >= self.quorum():
            self._become_leader()
            return
        request = {"type": MSG_REQUEST_VOTE, "term": self.current_term,
                   "candidate_id": self.node_id, "last_log_index": self.last_index,
                   "last_log_term": self.term_at(self.last_index)}
        for peer in self.members:
            if peer != self.node_id:
                self.transport.send(peer, request)

    def _become_leader(self) -> None:
        self.role = LEADER
        self._set_leader(self.node_id)
        for peer in self.members:
            self.next_index[peer] = self.last_index + 1
            self.match_index[peer] = 0
        self.log_.info("*** became LEADER for term %d with votes from %s ***",
                       self.current_term, sorted(self.votes_received))
        # A no-op entry from the new term lets the leader commit entries of earlier terms.
        self._append_local(ENTRY_NOOP, None)
        self._send_append_entries_to_all()

    # ================================================================== proposals (leader)
    def _append_local(self, entry_type: str, data) -> int:
        entry = {"term": self.current_term, "type": entry_type, "data": data}
        self.log.append(entry)
        self.storage.append([entry])
        if entry_type == ENTRY_CONFIG:
            self._recompute_config()
        self.match_index[self.node_id] = self.last_index
        return self.last_index

    def propose_command(self, command: dict) -> Optional[int]:
        """Append a client command to the log (leader only). Returns its index or None."""
        if self.role != LEADER:
            return None
        op_id = command.get("op_id")
        if op_id in self._inflight_op_ids or self.is_duplicate(op_id):
            return None  # retransmission of an operation that is already in the log
        self._inflight_op_ids.add(op_id)
        index = self._append_local(ENTRY_COMMAND, command)
        self._schedule_replication()
        self._advance_commit_index()
        return index

    def propose_membership(self, new_members: Dict[str, dict]) -> Tuple[bool, str]:
        """Single-server membership change. Only one change may be in progress at a time."""
        if self.role != LEADER:
            return False, "not the leader"
        if self.config_index > self.commit_index:
            return False, "another membership change is still in progress"
        added = sorted(set(new_members) - set(self.members))
        removed = sorted(set(self.members) - set(new_members))
        if len(added) + len(removed) > 1:
            return False, "only one node can be added or removed at a time"
        index = self._append_local(ENTRY_CONFIG, {"members": new_members})
        self.log_.info("proposed membership change at index %d: +%s -%s", index, added, removed)
        self._schedule_replication()
        self._advance_commit_index()
        return True, f"membership change appended at index {index}"

    def _schedule_replication(self) -> None:
        """Batch all proposals made in the same event-loop iteration into one AppendEntries."""
        if not self._replication_scheduled:
            self._replication_scheduled = True
            asyncio.get_event_loop().call_soon(self._flush_replication)

    def _flush_replication(self) -> None:
        self._replication_scheduled = False
        if self.role == LEADER:
            self._send_append_entries_to_all()

    # ================================================================== replication (leader)
    def _send_append_entries_to_all(self) -> None:
        self.last_heartbeat_sent = time.monotonic()
        for peer in self.members:
            if peer != self.node_id:
                self._send_append_entries(peer)

    def _send_append_entries(self, peer: str) -> None:
        next_idx = min(self.next_index.get(peer, self.last_index + 1), self.last_index + 1)
        prev_index = next_idx - 1
        entries = self.log[prev_index: prev_index + self.max_batch]
        self.transport.send(peer, {
            "type": MSG_APPEND_ENTRIES, "term": self.current_term, "leader_id": self.node_id,
            "prev_log_index": prev_index, "prev_log_term": self.term_at(prev_index),
            "entries": entries, "leader_commit": self.commit_index,
        })

    def _advance_commit_index(self) -> None:
        """Commit the highest index stored on a majority (only entries of the current term)."""
        if self.role != LEADER:
            return
        for n in range(self.last_index, self.commit_index, -1):
            if self.term_at(n) != self.current_term:
                break  # Raft 5.4.2: never count replicas for entries of older terms
            replicas = sum(1 for peer in self.members
                           if (self.last_index if peer == self.node_id
                               else self.match_index.get(peer, 0)) >= n)
            if replicas >= self.quorum():
                self.commit_index = n
                self._apply_committed()
                # Tell followers about the new commit index right away instead of
                # waiting for the next heartbeat (cuts follower latency by ~1 heartbeat).
                if len(self.members) > 1:
                    self._schedule_replication()
                break

    # ================================================================== applying
    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            if entry["type"] == ENTRY_COMMAND:
                self._inflight_op_ids.discard(entry["data"].get("op_id"))
            try:
                self.on_apply(self.last_applied, entry)
            except Exception:
                self.log_.exception("state machine failed to apply entry %d", self.last_applied)

    # ================================================================== membership
    def _recompute_config(self, notify: bool = True) -> None:
        """Current config = latest config entry in the log (committed or not)."""
        members, config_index = None, 0
        for i in range(len(self.log), 0, -1):
            if self.log[i - 1]["type"] == ENTRY_CONFIG:
                members, config_index = self.log[i - 1]["data"]["members"], i
                break
        if members is None:
            members = self.bootstrap_members
        self.config_index = config_index
        if members == self.members:
            return
        old = set(self.members)
        self.members = {k: dict(v) for k, v in members.items()}
        self.transport.set_members(self.members)
        for peer in self.members:
            self.next_index.setdefault(peer, self.last_index + 1)
            self.match_index.setdefault(peer, 0)
        if notify:
            self.log_.info("cluster membership is now %s (added %s, removed %s, config index %d)",
                           sorted(self.members), sorted(set(self.members) - old),
                           sorted(old - set(self.members)), config_index)
            self.on_membership_change(self.members)

    # ================================================================== message handling
    def handle_message(self, msg: dict) -> None:
        mtype = msg.get("type")
        term = int(msg.get("term", 0))

        if mtype == MSG_REQUEST_VOTE and term > self.current_term and self._heard_from_leader_recently():
            # Raft thesis 4.2.3: a server that hears from a live leader ignores vote requests,
            # so a removed or partitioned node cannot disrupt a healthy cluster.
            self.log_.info("ignoring vote request from %s (term %d): current leader %s is alive",
                           msg.get("candidate_id"), term, self.leader_id)
            return

        if term > self.current_term:
            self._become_follower(term)

        if mtype == MSG_REQUEST_VOTE:
            self._on_request_vote(msg)
        elif mtype == MSG_REQUEST_VOTE_REPLY:
            self._on_request_vote_reply(msg)
        elif mtype == MSG_APPEND_ENTRIES:
            self._on_append_entries(msg)
        elif mtype == MSG_APPEND_ENTRIES_REPLY:
            self._on_append_entries_reply(msg)

    def _on_request_vote(self, msg: dict) -> None:
        candidate = msg["candidate_id"]
        my_last = (self.term_at(self.last_index), self.last_index)
        candidate_last = (msg["last_log_term"], msg["last_log_index"])
        log_ok = candidate_last >= my_last  # candidate's log is at least as up-to-date
        granted = (msg["term"] == self.current_term and
                   self.voted_for in (None, candidate) and log_ok)
        if granted:
            self.voted_for = candidate
            self._persist_meta()
            self._reset_election_timer()
            self.log_.info("voted for %s in term %d", candidate, self.current_term)
        else:
            self.log_.info("rejected vote for %s in term %d (voted_for=%s, log_ok=%s)",
                           candidate, msg["term"], self.voted_for, log_ok)
        self.transport.send(candidate, {"type": MSG_REQUEST_VOTE_REPLY,
                                        "term": self.current_term, "vote_granted": granted})

    def _on_request_vote_reply(self, msg: dict) -> None:
        if self.role != CANDIDATE or msg["term"] != self.current_term or not msg["vote_granted"]:
            return
        self.votes_received.add(msg["src"])
        valid_votes = self.votes_received & set(self.members)
        self.log_.info("received vote from %s (%d/%d needed)",
                       msg["src"], len(valid_votes), self.quorum())
        if len(valid_votes) >= self.quorum():
            self._become_leader()

    def _on_append_entries(self, msg: dict) -> None:
        leader = msg["leader_id"]

        def reply(success: bool, match_index: int = 0, conflict_index: int = 0) -> None:
            self.transport.send(leader, {"type": MSG_APPEND_ENTRIES_REPLY, "term": self.current_term,
                                         "success": success, "match_index": match_index,
                                         "conflict_index": conflict_index})

        if msg["term"] < self.current_term:
            reply(False)  # stale leader; our higher term makes it step down
            return
        if self.role != FOLLOWER:
            self._become_follower(msg["term"])  # a leader exists for this term
        self._set_leader(leader)
        self.last_leader_contact = time.monotonic()
        self._reset_election_timer()

        prev_index, prev_term = msg["prev_log_index"], msg["prev_log_term"]
        if prev_index > self.last_index:
            reply(False, conflict_index=self.last_index + 1)
            return
        if prev_index > 0 and self.term_at(prev_index) != prev_term:
            # Skip back over the whole conflicting term in one round trip.
            conflict_term = self.term_at(prev_index)
            conflict_index = prev_index
            while conflict_index > 1 and self.term_at(conflict_index - 1) == conflict_term:
                conflict_index -= 1
            reply(False, conflict_index=conflict_index)
            return

        entries: List[dict] = msg["entries"]
        new_entries: List[dict] = []
        truncated = False
        for offset, entry in enumerate(entries):
            index = prev_index + 1 + offset
            if index <= self.last_index:
                if self.term_at(index) == entry["term"]:
                    continue  # already have it
                if index <= self.commit_index:
                    self.log_.error("BUG: leader tried to overwrite committed entry %d", index)
                    return
                self.log_.warning("log conflict at index %d: dropping %d uncommitted entries",
                                  index, self.last_index - index + 1)
                del self.log[index - 1:]
                self.storage.rewrite(self.log)
                truncated = True
            new_entries = entries[offset:]
            break
        if new_entries:
            self.log.extend(new_entries)
            self.storage.append(new_entries)
        if truncated or any(e["type"] == ENTRY_CONFIG for e in new_entries):
            self._recompute_config()

        match_index = prev_index + len(entries)
        if msg["leader_commit"] > self.commit_index:
            self.commit_index = max(self.commit_index, min(msg["leader_commit"], match_index))
            self._apply_committed()
        reply(True, match_index=match_index)

    def _on_append_entries_reply(self, msg: dict) -> None:
        if self.role != LEADER or msg["term"] != self.current_term:
            return
        peer = msg["src"]
        if peer not in self.members:
            return
        if msg["success"]:
            if msg["match_index"] > self.match_index.get(peer, 0):
                self.match_index[peer] = msg["match_index"]
            self.next_index[peer] = max(self.next_index.get(peer, 1), msg["match_index"] + 1)
            self._advance_commit_index()
            if self.next_index[peer] <= self.last_index:
                self._send_append_entries(peer)  # follower is behind: keep streaming
        else:
            hint = msg.get("conflict_index") or 1
            current = self.next_index.get(peer, self.last_index + 1)
            self.next_index[peer] = max(1, min(current - 1, hint))
            self._send_append_entries(peer)

    # ================================================================== status
    def status(self) -> dict:
        return {
            "role": self.role,
            "term": self.current_term,
            "leader": self.leader_id,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "log_length": self.last_index,
            "members": sorted(self.members),
            "quorum": self.quorum(),
            "elections_started": self.elections_started,
            "replication": ({p: {"match": self.match_index.get(p, 0),
                                 "next": self.next_index.get(p, 0)}
                             for p in self.members if p != self.node_id}
                            if self.role == LEADER else None),
        }
