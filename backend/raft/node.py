"""Raft: leader election, log replication, commit and membership changes.

Section numbers in comments refer to Ongaro's thesis ("Consensus: Bridging
Theory and Practice"). On top of the basic algorithm this has the pre-vote
(9.6), the rule that a node ignores vote requests while its leader is alive
(4.2.3) and a leader that steps down when it loses its majority (6.2).
"""

import asyncio
import logging
import random
import time

from .log import RaftLog
from .messages import (APPEND_ENTRIES, APPEND_ENTRIES_REPLY, CANDIDATE, ENTRY_COMMAND, ENTRY_CONFIG,
                       ENTRY_NOOP, FOLLOWER, LEADER, REQUEST_VOTE, REQUEST_VOTE_REPLY)

MAX_BATCH_BYTES = 1024 * 1024   # soft limit for one AppendEntries message
APPLY_CHUNK = 200               # entries applied in one go before other work gets a turn
NEVER = float("-inf")           # the clock can start near zero, so 0 is not "long ago"

logger = logging.getLogger("synboard.raft")


class RaftNode:
    def __init__(self, node_id, transport, storage, bootstrap_members,
                 on_apply, on_membership_change, is_duplicate,
                 heartbeat_interval=0.25, election_timeout=(1.5, 3.0), max_batch=64,
                 clock=time.monotonic, addresses=None):
        self.node_id = node_id
        self.transport = transport
        self.storage = storage
        self.on_apply = on_apply
        self.on_membership_change = on_membership_change
        self.is_duplicate = is_duplicate
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout
        self.max_batch = max_batch
        self.clock = clock

        # on disk
        self.log = RaftLog(storage)
        self.current_term, self.voted_for = self.log.load()
        self.storage_error = None       # set while writes to disk are failing

        self.role = FOLLOWER
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.elections_started = 0
        self._votes = set()
        self._pre_votes = None          # ids that said yes, while we are asking
        self._last_leader_contact = NEVER
        self._election_deadline = 0.0

        # only used while leader
        self.next_index = {}
        self.match_index = {}
        self._last_ack = {}             # peer -> when it last answered
        self._leaving = {}              # removed peer -> index of the entry that removed it
        self._inflight = set()          # op ids in the log that are not applied yet
        self._last_broadcast = NEVER
        self._replication_scheduled = False

        # the newest config entry in the log wins, even before it is committed (4.1)
        self.bootstrap_members = dict(bootstrap_members)
        self.addresses = dict(addresses or {})  # from the cluster file, see _reload_config
        self.members = {}
        self.config_index = 0
        self._reload_config(notify=False)
        self._reset_election_timer()

        logger.info("loaded term=%d voted_for=%s log_length=%d members=%s",
                    self.current_term, self.voted_for, self.log.last_index, sorted(self.members))

    def quorum(self):
        return len(self.members) // 2 + 1

    def is_leader(self):
        return self.role == LEADER

    async def run(self):
        interval = min(0.05, self.heartbeat_interval / 2)
        while True:
            await asyncio.sleep(interval)
            try:
                self.tick()
            except Exception:
                logger.exception("error in raft tick")

    def tick(self):
        # The leader sends a heartbeat every 250 ms. A follower that hears no
        # leader within 1.5-3 s starts an election, beginning with a pre-vote.
        now = self.clock()
        if self.role == LEADER:
            if not self._majority_answered_recently(now):
                self._step_down("no answer from a majority of the cluster")
            elif now - self._last_broadcast >= self.heartbeat_interval:
                self._broadcast_append_entries()
        elif now >= self._election_deadline:
            self._reset_election_timer()
            # a node that is still joining, or was removed, never stands for election
            if self.node_id in self.members:
                self._start_pre_vote()

    def handle_message(self, msg):
        kind = msg.get("type")
        pre_vote = msg.get("pre_vote", False)
        if kind == REQUEST_VOTE and pre_vote:
            self._on_pre_vote(msg)
            return
        if kind == REQUEST_VOTE_REPLY and pre_vote:
            self._on_pre_vote_reply(msg)
            return

        term = msg["term"]
        if kind == REQUEST_VOTE and term > self.current_term and self._leader_is_alive():
            # 4.2.3: a node that was removed or cut off must not be able to
            # take a working cluster to a new term
            logger.info("ignoring vote request from %s (term %d), leader %s is alive",
                        msg.get("candidate_id"), term, self.leader_id)
            return
        if term > self.current_term:
            self._become_follower(term)

        if kind == REQUEST_VOTE:
            self._on_request_vote(msg)
        elif kind == REQUEST_VOTE_REPLY:
            self._on_request_vote_reply(msg)
        elif kind == APPEND_ENTRIES:
            self._on_append_entries(msg)
        elif kind == APPEND_ENTRIES_REPLY:
            self._on_append_entries_reply(msg)

    # -- elections

    def _reset_election_timer(self):
        self._election_deadline = self.clock() + random.uniform(*self.election_timeout)

    def _start_pre_vote(self):
        # 9.6: ask who would vote for us before touching the term. A node
        # that cannot reach a majority keeps asking without disturbing anyone.
        still_asking = self._pre_votes is not None
        self.role = FOLLOWER
        self.leader_id = None
        self._pre_votes = {self.node_id}
        logger.log(logging.DEBUG if still_asking else logging.INFO,
                   "election timeout, asking %s for pre-votes (term %d)",
                   sorted(p for p in self.members if p != self.node_id), self.current_term + 1)
        if self._is_majority(self._pre_votes):
            self._start_election()
        else:
            self._send_to_peers(self._vote_request(self.current_term + 1, pre_vote=True))

    def _start_election(self):
        term = self.current_term + 1
        if not self._save_term_and_vote(term, self.node_id):
            return      # a vote that is not on disk could be cast twice after a crash
        self.current_term, self.voted_for = term, self.node_id
        self.role = CANDIDATE
        self.leader_id = None
        self._pre_votes = None
        self._votes = {self.node_id}
        self.elections_started += 1
        self._reset_election_timer()
        logger.info("starting election for term %d", term)
        if self._is_majority(self._votes):
            self._become_leader()
        else:
            self._send_to_peers(self._vote_request(term))

    def _vote_request(self, term, pre_vote=False):
        request = {"type": REQUEST_VOTE, "term": term, "candidate_id": self.node_id,
                   "last_log_index": self.log.last_index, "last_log_term": self.log.last_term}
        if pre_vote:
            request["pre_vote"] = True
        return request

    def _on_pre_vote(self, msg):
        granted = (msg["term"] > self.current_term
                   and not self._leader_is_alive()
                   and self._log_is_current(msg))
        # A yes repeats the term that was asked about, a no carries our own
        # term so that a node which fell behind can catch up.
        self.transport.send(msg["candidate_id"], {
            "type": REQUEST_VOTE_REPLY, "pre_vote": True, "vote_granted": granted,
            "term": msg["term"] if granted else self.current_term})

    def _on_pre_vote_reply(self, msg):
        if self._pre_votes is None:
            return
        if msg["vote_granted"]:
            if msg["term"] == self.current_term + 1:
                self._pre_votes.add(msg["src"])
                if self._is_majority(self._pre_votes):
                    self._start_election()
        elif msg["term"] > self.current_term:
            self._become_follower(msg["term"])

    def _on_request_vote(self, msg):
        candidate = msg["candidate_id"]
        log_ok = self._log_is_current(msg)
        granted = msg["term"] == self.current_term and self.voted_for in (None, candidate) and log_ok
        if granted and self.voted_for is None:
            granted = self._save_term_and_vote(self.current_term, candidate)
        if granted:
            self.voted_for = candidate
            self._reset_election_timer()
            logger.info("voted for %s in term %d", candidate, self.current_term)
        else:
            logger.info("no vote for %s in term %d (voted_for=%s, log_ok=%s)",
                        candidate, msg["term"], self.voted_for, log_ok)
        self.transport.send(candidate, {"type": REQUEST_VOTE_REPLY, "term": self.current_term,
                                        "vote_granted": granted})

    def _on_request_vote_reply(self, msg):
        if self.role != CANDIDATE or msg["term"] != self.current_term or not msg["vote_granted"]:
            return
        self._votes.add(msg["src"])
        if self._is_majority(self._votes):
            self._become_leader()

    def _log_is_current(self, msg):
        # 5.4.1: only vote for a log that is at least as up to date as ours
        return (msg["last_log_term"], msg["last_log_index"]) >= (self.log.last_term, self.log.last_index)

    def _is_majority(self, voters):
        return len(voters & set(self.members)) >= self.quorum()

    def _leader_is_alive(self):
        if self.role == LEADER:
            return True
        return (self.leader_id is not None
                and self.clock() - self._last_leader_contact < self.election_timeout[0])

    def _become_follower(self, term):
        if term > self.current_term:
            logger.info("term %d -> %d", self.current_term, term)
            # If this cannot be saved we carry on with the term in memory: it
            # only matters once we vote, and a vote must reach the disk first.
            self._save_term_and_vote(term, None)
            self.current_term, self.voted_for = term, None
            self.leader_id = None
        if self.role != FOLLOWER:
            logger.info("%s -> follower (term %d)", self.role, self.current_term)
            self.role = FOLLOWER
            self._inflight.clear()
        if self.leader_id == self.node_id:
            self.leader_id = None
        self._pre_votes = None

    def _become_leader(self):
        self.role = LEADER
        self.leader_id = self.node_id
        self._leaving.clear()
        now = self.clock()
        for peer in self.members:
            self.next_index[peer] = self.log.last_index + 1
            self.match_index[peer] = 0
            self._last_ack[peer] = now
        logger.info("became leader for term %d with votes from %s", self.current_term, sorted(self._votes))
        # 5.4.2: entries of earlier terms only commit together with one of ours
        if self._append_as_leader(ENTRY_NOOP, None):
            self._broadcast_append_entries()
            self._advance_commit_index()    # a cluster of one already has its majority

    def _step_down(self, reason):
        logger.warning("stepping down as leader of term %d: %s", self.current_term, reason)
        self.role = FOLLOWER
        self.leader_id = None
        self._inflight.clear()
        self._reset_election_timer()

    def _majority_answered_recently(self, now):
        # 6.2: without this a leader that can send but not receive would keep
        # its followers quiet for ever while committing nothing
        window = self.election_timeout[1]
        answering = {peer for peer in self.members
                     if peer == self.node_id or now - self._last_ack.get(peer, NEVER) < window}
        return len(answering) >= self.quorum()

    def _set_leader(self, leader_id):
        if leader_id != self.leader_id:
            self.leader_id = leader_id
            logger.info("leader for term %d is %s", self.current_term, leader_id)

    # -- proposals, leader only

    def propose_command(self, command):
        """Appends a whiteboard operation. Returns its index, or None if not taken."""
        if self.role != LEADER:
            return None
        op_id = command.get("op_id")
        if op_id in self._inflight or self.is_duplicate(op_id):
            return None     # a retry of something that is already in the log
        index = self._append_as_leader(ENTRY_COMMAND, command)
        if index:
            self._inflight.add(op_id)
            self._schedule_replication()
            self._advance_commit_index()
        return index

    def propose_membership(self, new_members):
        """Adds or removes one node (4.1). Returns (accepted, message)."""
        if self.role != LEADER:
            return False, "not the leader"
        if self.config_index > self.commit_index:
            return False, "another membership change is still in progress"
        if self.log.term_at(self.commit_index) != self.current_term:
            # two leaders could otherwise each change an old configuration
            # and end up with majorities that do not overlap
            return False, "the leader has not committed an entry in its term yet"
        added = sorted(set(new_members) - set(self.members))
        removed = sorted(set(self.members) - set(new_members))
        if len(added) + len(removed) > 1:
            return False, "only one node can be added or removed at a time"

        index = self._append_as_leader(ENTRY_CONFIG, {"members": new_members})
        if not index:
            return False, "could not write to the log"
        for peer in removed:
            self._leaving[peer] = index
        logger.info("membership change at index %d: +%s -%s", index, added, removed)
        self._schedule_replication()
        self._advance_commit_index()
        return True, f"membership change appended at index {index}"

    def _append_as_leader(self, entry_type, data):
        entry = {"term": self.current_term, "type": entry_type, "data": data}
        if not self._write_entries([entry]):
            # Let a node with a working disk lead, and sit the next elections
            # out: we would only win them and fail in the same way again.
            self._step_down("cannot write to the log")
            self._election_deadline = self.clock() + 10 * self.election_timeout[1]
            return None
        if entry_type == ENTRY_CONFIG:
            self._reload_config()
        return self.log.last_index

    # -- replication, leader side

    def _schedule_replication(self):
        # everything proposed in one pass of the event loop goes out in one message
        if not self._replication_scheduled:
            self._replication_scheduled = True
            asyncio.get_running_loop().call_soon(self._flush_replication)

    def _flush_replication(self):
        self._replication_scheduled = False
        if self.role == LEADER:
            self._broadcast_append_entries()

    def _broadcast_append_entries(self):
        self._last_broadcast = self.clock()
        for peer in self.members:
            if peer != self.node_id:
                self._send_append_entries(peer)
        # A removed node gets no more heartbeats. It has to see the entry that
        # removed it first, or it would keep trying to get itself elected.
        for peer in list(self._leaving):
            self._send_append_entries(peer)

    def _send_append_entries(self, peer):
        next_index = min(self.next_index.get(peer, self.log.last_index + 1), self.log.last_index + 1)
        prev_index = next_index - 1
        self.transport.send(peer, {
            "type": APPEND_ENTRIES, "term": self.current_term, "leader_id": self.node_id,
            "prev_log_index": prev_index, "prev_log_term": self.log.term_at(prev_index),
            "entries": self.log.batch_from(next_index, self.max_batch, MAX_BATCH_BYTES),
            "leader_commit": self.commit_index,
        })

    def _on_append_entries_reply(self, msg):
        if self.role != LEADER or msg["term"] != self.current_term:
            return
        peer = msg["src"]
        if peer not in self.members and peer not in self._leaving:
            return
        self._last_ack[peer] = self.clock()

        if not msg["success"]:
            # back up to where the follower says its log stops matching
            hint = msg.get("conflict_index") or 1
            behind = self.next_index.get(peer, self.log.last_index + 1) - 1
            self.next_index[peer] = max(1, min(behind, hint))
            self._send_append_entries(peer)
            return

        match = msg["match_index"]
        self.match_index[peer] = max(self.match_index.get(peer, 0), match)
        self.next_index[peer] = max(self.next_index.get(peer, 1), match + 1)
        if peer in self._leaving:
            if match >= self._leaving[peer]:
                del self._leaving[peer]
            return
        self._advance_commit_index()
        if self.next_index[peer] <= self.log.last_index:
            self._send_append_entries(peer)     # still behind, keep streaming

    def _advance_commit_index(self):
        if self.role != LEADER or not self.members:
            return
        stored = sorted((self._stored_up_to(peer) for peer in self.members), reverse=True)
        index = stored[self.quorum() - 1]       # the highest index a majority has
        # 5.4.2: copies are only counted for entries of the leader's own term
        if index > self.commit_index and self.log.term_at(index) == self.current_term:
            self.commit_index = index
            self._apply_committed()
            if len(self.members) > 1:
                # tell the followers now instead of with the next heartbeat
                self._schedule_replication()

    def _stored_up_to(self, peer):
        return self.log.last_index if peer == self.node_id else self.match_index.get(peer, 0)

    # -- replication, follower side

    def _on_append_entries(self, msg):
        leader = msg["leader_id"]
        if msg["term"] < self.current_term:
            self._reply(leader, False)      # our term in the reply makes the old leader step down
            return
        if self.role != FOLLOWER:
            self._become_follower(msg["term"])
        self._pre_votes = None
        self._set_leader(leader)
        self._last_leader_contact = self.clock()
        self._reset_election_timer()

        prev_index, prev_term = msg["prev_log_index"], msg["prev_log_term"]
        if prev_index > self.log.last_index:
            self._reply(leader, False, conflict_index=self.log.last_index + 1)
            return
        if prev_index > 0 and self.log.term_at(prev_index) != prev_term:
            # skip the whole conflicting term in one round trip
            self._reply(leader, False, conflict_index=self._first_index_of_term(prev_index))
            return

        entries = msg["entries"]
        for offset, entry in enumerate(entries):
            index = prev_index + 1 + offset
            if index <= self.log.last_index:
                if self.log.term_at(index) == entry["term"]:
                    continue        # already have this one
                if index <= self.commit_index:
                    logger.error("leader %s wants to replace committed entry %d", leader, index)
                    return
                if not self._drop_from(index):
                    return
            new = entries[offset:]
            if not self._write_entries(new):
                return      # disk trouble: stay silent, the leader sends it again
            if any(e["type"] == ENTRY_CONFIG for e in new):
                self._reload_config()
            break

        match = prev_index + len(entries)
        if msg["leader_commit"] > self.commit_index:
            self.commit_index = max(self.commit_index, min(msg["leader_commit"], match))
            self._apply_committed()
        self._reply(leader, True, match_index=match)

    def _reply(self, leader, success, match_index=0, conflict_index=0):
        self.transport.send(leader, {"type": APPEND_ENTRIES_REPLY, "term": self.current_term,
                                     "success": success, "match_index": match_index,
                                     "conflict_index": conflict_index})

    def _first_index_of_term(self, index):
        term = self.log.term_at(index)
        while index > 1 and self.log.term_at(index - 1) == term:
            index -= 1
        return index

    def _drop_from(self, index):
        logger.warning("log conflict at index %d, dropping %d uncommitted entries",
                       index, self.log.last_index - index + 1)
        try:
            self.log.truncate_from(index)
        except OSError as exc:
            return self._storage_failed(exc)
        self._reload_config()       # the dropped part may have held a membership entry
        return self._storage_ok()

    # -- applying

    def _apply_committed(self):
        budget = APPLY_CHUNK
        while self.last_applied < self.commit_index and budget:
            budget -= 1
            self.last_applied += 1
            entry = self.log.entry(self.last_applied)
            if entry["type"] == ENTRY_COMMAND:
                self._inflight.discard(entry["data"].get("op_id"))
            try:
                self.on_apply(self.last_applied, entry)
            except Exception:
                logger.exception("state machine failed on entry %d", self.last_applied)
        if self.last_applied < self.commit_index:
            # A restarted node replays its whole log here. Do it in pieces so
            # heartbeats are still sent and answered in between.
            asyncio.get_running_loop().call_soon(self._apply_committed)

    # -- membership

    def _reload_config(self, notify=True):
        index, members = self.log.latest_config()
        if members is None:
            members = self.bootstrap_members
        # The log remembers the addresses from when a node was added. After the
        # machines got new IPs the cluster file is right and the log is not.
        members = {peer: self.addresses.get(peer, info) for peer, info in members.items()}
        self.config_index = index
        if members == self.members:
            return
        before = set(self.members)
        self.members = {peer: dict(info) for peer, info in members.items()}
        self.transport.set_members(self.members)
        now = self.clock()
        for peer in set(self.members) - before:
            # a node that comes back may have an empty disk, start it from scratch
            self.next_index[peer] = self.log.last_index + 1
            self.match_index[peer] = 0
            self._last_ack[peer] = now
        if notify:
            logger.info("cluster members are now %s (added %s, removed %s, config index %d)",
                        sorted(self.members), sorted(set(self.members) - before),
                        sorted(before - set(self.members)), index)
            self.on_membership_change(self.members)

    # -- disk

    def _save_term_and_vote(self, term, voted_for):
        try:
            self.storage.save_meta(term, voted_for)
        except OSError as exc:
            return self._storage_failed(exc)
        return self._storage_ok()

    def _write_entries(self, entries):
        try:
            self.log.append(entries)
        except OSError as exc:
            return self._storage_failed(exc)
        return self._storage_ok()

    def _storage_failed(self, exc):
        if self.storage_error is None:      # once, not for every retry
            logger.error("cannot write Raft state to disk: %s", exc)
        self.storage_error = str(exc)
        return False

    def _storage_ok(self):
        if self.storage_error is not None:
            logger.info("writing to disk works again")
            self.storage_error = None
        return True

    def status(self):
        replication = None
        if self.role == LEADER:
            replication = {peer: {"match": self.match_index.get(peer, 0), "next": self.next_index.get(peer, 0)}
                           for peer in self.members if peer != self.node_id}
        return {
            "role": self.role,
            "term": self.current_term,
            "leader": self.leader_id,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "log_length": self.log.last_index,
            "members": sorted(self.members),
            "quorum": self.quorum(),
            "elections_started": self.elections_started,
            "replication": replication,
            "storage_error": self.storage_error,
        }

    def _send_to_peers(self, message):
        for peer in self.members:
            if peer != self.node_id:
                self.transport.send(peer, message)
