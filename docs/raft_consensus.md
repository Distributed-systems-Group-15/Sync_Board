# Raft Consensus & Fault Tolerance

SynBoard achieves strong consistency via **State Machine Replication (SMR)**: every node executes the exact same sequence of committed Raft log entries against `BoardStateMachine` ([backend/board/state_machine.py](file:///home/pushan/Projects/DS/Sync_Board/backend/board/state_machine.py)).

---

## 1. Persistent vs. Volatile State

Implemented in [backend/raft/node.py](file:///home/pushan/Projects/DS/Sync_Board/backend/raft/node.py) and [backend/raft/storage.py](file:///home/pushan/Projects/DS/Sync_Board/backend/raft/storage.py):

- **On Disk (`data/<node_id>/`):**
  - `raft_meta.json`: `current_term` and `voted_for`, written atomically via `.tmp` + `os.replace()`.
  - `raft_log.jsonl`: 1-indexed append-only log, one JSON object per line (`{"term", "type", "data"}` where `type` is `"command"`, `"config"`, or `"noop"`).
- **In Memory:**
  - `role` (`follower`, `candidate`, `leader`), `leader_id`.
  - `commit_index` and `last_applied`.
  - Leader tracking: `next_index[peer]`, `match_index[peer]`, `_last_ack[peer]`.

---

## 2. Leader Election & Safeguards

- **Timing (`Timing` in `backend/config.py`):**
  - Leader heartbeat interval: `0.25s`.
  - Randomized follower election timeout: `1.5–3.0s`.
  - Quorum: `len(members) // 2 + 1`.
- **Three Production Safeguards (Ongaro Thesis):**
  1. **Pre-Vote (§9.6 — `_start_pre_vote`):** Before incrementing `current_term`, a candidate asks peers if it *would* win (`pre_vote=True`). Isolated or firewalled nodes cannot inflate terms and disrupt a healthy cluster.
  2. **Leader Stickiness (§4.2.3 — `_leader_is_alive`):** Nodes ignore `RequestVote` while they have heard from their leader within `election_timeout[0]` (`1.5s`).
  3. **Check Quorum (§6.2 — `_majority_answered_recently`):** A leader that receives no response from a majority within `election_timeout[1]` (`3.0s`) steps down to `FOLLOWER`.
- **Log Completeness (§5.4.1 — `_log_is_current`):** Voters only grant votes if `(last_log_term, last_log_index) >= (self.log.last_term, self.log.last_index)`.
- **No-Op on Election (§5.4.2):** A newly elected leader appends `ENTRY_NOOP` in its new term so earlier-term entries can commit safely.

---

## 3. Log Replication & Consistency

1. **Event-Loop Batching:** `propose_command()` schedules `_flush_replication()` via `loop.call_soon()`, grouping concurrent operations into one `AppendEntries` RPC.
2. **Conflict Resolution:** Followers verify `prev_log_index` and `prev_log_term`. On mismatch, they return `conflict_index` pointing to the first index of the conflicting term (`_first_index_of_term`), letting the leader back up in one round trip per term.
3. **Fast Commit Broadcast:** When a majority stores an entry from `self.current_term`, `_advance_commit_index()` advances `commit_index`, applies entries locally, and immediately schedules replication so followers learn `leader_commit` without waiting for the next heartbeat.
4. **Chunked Replay:** `_apply_committed()` processes up to `APPLY_CHUNK = 200` entries per event-loop turn so replaying a large log on restart does not starve heartbeats.

---

## 4. Dynamic Membership (`ENTRY_CONFIG`)

Implemented in [backend/services/membership.py](file:///home/pushan/Projects/DS/Sync_Board/backend/services/membership.py) and `RaftNode.propose_membership()`:
- **One Change at a Time (§4.1):** Rejects concurrent membership changes while `config_index > commit_index`, or before the leader has committed an entry in its current term.
- **Adding Nodes (`--join`):** `join_loop()` retries `JOIN_REQUEST` every `2.0s` until the node is admitted by the leader.
- **Removing Nodes (`POST /api/cluster/remove?node=<id>`):**
  - **Forceful Leader Removal Not Allowed:** `MembershipService.remove()` explicitly rejects removing the leader (`"the leader cannot remove itself"`). Only followers can be removed cleanly; a crashed leader is replaced by Raft election.
  - Removed peers remain in `_leaving` until they acknowledge the config entry that removed them, ensuring they stop participating and instruct their browsers to fail over.

---

## 5. Failure Handling Matrix

| Failure Mode | System Behavior |
|---|---|
| **Follower crash** | Cluster continues if `quorum()` remains; restarted follower reloads WAL and catches up via `AppendEntries`. |
| **Leader crash** | New leader elected in ~2–4s; `OperationService.retry_loop()` retries uncommitted ops (up to `30s`); `op_id` deduplication prevents duplicates. |
| **Browser's node crashes** | `connection.js` fails over to another node, receives `welcome` snapshot, and resends unacknowledged ops. |
| **Network partition** | Minority side cannot elect a leader or commit; isolated leader steps down via Check Quorum within `3.0s`. |
| **Torn disk write** | `RaftStorage._load_log()` detects and truncates incomplete trailing bytes on startup. |
| **Disk full / I/O error** | Leader steps down (`_step_down("cannot write to the log")`); follower stops acking; `storage_error` appears in `/api/status` and `/dashboard`. |
