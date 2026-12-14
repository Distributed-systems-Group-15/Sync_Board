# SynBoard — Project Summary & Presentation Guide

**SynBoard** is a real-time, Miro-like collaborative whiteboard backed by a fault-tolerant **cluster of server nodes** using the **Raft consensus algorithm**. Any node can crash and the board continues working as long as a majority (quorum) of nodes is alive.

> **Total Presentation Target:** 10 minutes (Introduction: 2m · Tech & Architecture: 2.5m · Distributed Systems: 2m · Consensus & Fault Tolerance: 2m · Scalability & Future Scope: 1.5m)

---

## 1. Introduction — *Dhruv* (2 Slides · 2 mins)

### Team Members
- **Dhruv** — Introduction & Overview
- **Laiba** - Tach and Architecture 
- **Siri** — Distributed Systems (Statefulness & Data Consistency)
- **Pushan** — Consensus & Fault Tolerance

### Project Overview
- **Problem:** A single whiteboard server is a single point of failure. If it crashes, everyone loses access or state diverges.
- **Solution:** **SynBoard** replicates the whiteboard across a cluster of independent server nodes (`synboard-1`, `synboard-2`, `synboard-3`, …) using **Raft**.
- **Key Capabilities:**
  - **Collaborative Whiteboard:** Pen, eraser, rectangle, ellipse, line, arrow, text (double-click to edit), select/move/restyle/delete, per-user undo/redo, live cursors, online user list, and multiple boards (`/?board=<name>`).
  - **Cluster & Failover:** Browsers can connect to *any* node. If that node crashes, the browser automatically fails over to another healthy node.
  - **Live Observability:** Built-in cluster dashboard (`/dashboard`) showing roles, terms, commit/applied indices, SHA-256 state digests, and node membership, plus a benchmarking tool (`scripts/benchmark.py`).

---

## 2. Tech Used & Architecture (2 Slides · 2.5 mins)

### Tech Stack
- **Backend Language & Runtime:** **Python 3** (standard library only — zero external dependencies). Uses `asyncio` for concurrent networking and event-loop batching.
- **Consensus Engine:** Custom **Raft** implementation (`synboard/raft/`) with persistent write-ahead logging (WAL).
- **Inter-Node Communication:** **TCP** with newline-delimited JSON (**JSON-lines**) on port `9000` (`synboard/transport.py`).
- **Client-Server Communication:** Custom **HTTP/1.1** server + **RFC 6455 WebSockets** (`/ws`) on port `8000` (`synboard/api/`).
- **Frontend:** Plain **HTML5 Canvas**, **CSS**, and **ES6 JavaScript modules** (`frontend/`) structured as MVC (`board.js` model, `render.js` view, `tools.js` controller, `connection.js` failover).
  - *Note:* An earlier UI prototype in `sync_board/` explored React + Vite, while the final `synboard` system uses zero-dependency HTML/JS so every node serves static files directly with no build step on VMs or laptops.
- **Deployment & Testing:** `scripts/run_local.sh` (local cluster), `scripts/cluster.sh` (Multipass VMs), `config/cluster.lan.json` (LAN), and Python `unittest` (215 tests).

### Layered Node Architecture
Every node runs the same Python process, organized into strict layers (each layer only calls the layers below it):

```
   Browsers (WebSocket / HTTP)
      │
┌─────▼──────────────────────────────────────────────────────────────┐
│ api/        HTTP/1.1 server, static files, WebSocket sessions      │
├────────────────────────────────────────────────────────────────────┤
│ services/   operations · presence · membership · status            │
├──────────────────────────────┬─────────────────────────────────────┤
│ board/   the whiteboard      │ raft/   consensus: leader, log,     │
│          (state machine)     │         commit, WAL on disk         │
├──────────────────────────────┴─────────────────────────────────────┤
│ transport.py   JSON-lines over TCP  ·  disk storage (raft/)        │
└─────▲──────────────────────────────────────────────────────────────┘
      │
  Other Nodes
```

### Write Path (When a User Draws a Stroke)
1. Browser draws the stroke immediately (**optimistic UI**, marked pending) and sends `op` over WebSocket to its connected node (e.g., `synboard-1`).
2. If `synboard-1` is a follower, it forwards `ClientRequest` over TCP to the **Leader** (`synboard-2`).
3. The Leader appends the operation to its Raft log on disk and broadcasts `AppendEntries` to followers.
4. Once a **majority** acknowledges, the entry is **committed**.
5. Every node applies the committed entry to its `BoardStateMachine` in log order and sends `applied` (and `ack` to the author's node → browser).

---

## 3. Distributed Systems — *Siri* (2 mins)

### Statefulness
SynBoard is a **stateful** distributed system using **State Machine Replication (SMR)**:
- **Replicated Board State (`BoardStateMachine`):** Every node holds the full state of all boards: `board_id → {object_id → object}`. State only mutates by applying committed Raft log entries.
- **Durable Raft State (`raft/storage.py`):** Each node persists `current_term`, `voted_for`, and the `log` (`raft_meta.json`, `raft_log.jsonl`) to disk before acknowledging RPCs or votes.
- **Ephemeral / Per-Node State:** Connected browser WebSocket sessions, pending/in-flight browser operations (`op_id`), and live peer presence/cursor positions.

### Data Consistency
- **Strong Consistency (Linearizable Log Order):** Every board mutation (`add`, `update`, `delete`, `clear`, `batch`) goes through the single Raft leader and is committed only after a majority stores it. All nodes apply entries in the exact same log index order.
- **Conflict Resolution:** Concurrent edits to the same object are ordered by the Raft log — the later log entry wins. Updates to an already-deleted object are ignored so deleted objects never resurrect.
- **Exactly-Once Semantics:** Every operation carries a unique `op_id`. Browsers and follower nodes retry unacknowledged operations until confirmed; `BoardStateMachine` tracks applied `op_id`s and skips duplicates, making retries and failover safe.
- **Cryptographic Proof of Consistency:** Every node maintains a **SHA-256 hash chain digest** over all applied operations. Nodes at the same `last_applied` index always have the identical digest (verified live on `/dashboard` and after every `benchmark.py` run).
- **Hybrid Consistency (Weak Consistency for Ephemeral Data):** Live mouse **cursors** and **online presence** bypass Raft and are broadcast directly between nodes every second. Dropping or reordering a cursor update is harmless and avoids unnecessary consensus latency.

---

## 4. Consensus (Raft) & Fault Tolerance (2 mins)

### Raft Consensus
- **Leader Election:** One leader per term; sends heartbeats every **250 ms**. Followers start an election if silent for **1.5–3.0 s**. Candidates need votes from a majority (`⌊N/2⌋ + 1`) and only nodes with an up-to-date log can win.
- **Three Production Safeguards (Ongaro Thesis):**
  1. **Pre-Vote (§9.6):** A node asks peers if it *would* win before incrementing its term — prevents a partitioned/firewalled node from disrupting a healthy cluster.
  2. **Leader Stickiness (§4.2.3):** Nodes ignore `RequestVote` while they still hear from a live leader.
  3. **Check Quorum (§6.2):** A leader that receives no replies from a majority within an election timeout steps down instead of pretending to lead.
- **Dynamic Membership:** Cluster membership changes (`--join` or `/api/cluster/remove`) are committed as `ENTRY_CONFIG` entries in the Raft log, one node at a time.

### Fault Tolerance
- **Quorum Survival:** With $N$ nodes, the cluster tolerates $\lfloor (N-1)/2 \rfloor$ failures (3 nodes survive 1 crash; 5 nodes survive 2 crashes).
- **Leader Crash:**
  - If the leader crashes (`kill -9`), followers time out and elect a new leader in **~2–4 seconds**.
  - Browsers connected to the dead node automatically fail over to another node in the cluster list, receive a fresh snapshot (`welcome`), and resend any unacknowledged operations (deduplicated via `op_id`).
- **Forceful Leader Removal — Not Allowed:**
  - In `synboard/services/membership.py` (`MembershipService.remove()`), **removing the current leader is explicitly disallowed** (`"the leader cannot remove itself"`).
  - *Why:* Allowing a leader to remove itself forcefully risks destabilizing quorum/leadership handoff and leaves the cluster without a clean coordinator during the config commit. Only **followers** can be removed via `POST /api/cluster/remove?node=<id>`; if a leader truly fails, Raft's election protocol replaces it safely.
- **Crash Recovery & Disk Safety:**
  - Half-written last log entries (torn writes) are detected and truncated on restart; the leader repairs missing entries via `AppendEntries`.
  - On disk write failure (e.g., disk full), a node stops voting and acknowledging, surfaces the error on `/dashboard`, and resumes once disk space recovers.
  - Bounded send queues per peer and per browser prevent a single slow client or node from blocking the rest of the cluster.

---

## 5. Scalability & Future Scope (1.5 mins)

### Current Prototype Performance & Scaling
- **Dynamic Cluster Growth:** Nodes can join at runtime (`scripts/run_local.sh add 4` or `--join <host>:9000`) and automatically receive the full log/board state.
- **Latency Optimizations:**
  - Immediate commit announcements (followers don't wait for the next 250 ms heartbeat).
  - Event-loop batching (multiple proposals in one tick go out in a single `AppendEntries`).
  - Pipelining (multiple in-flight ops per client).
- **Measured Benchmarks (`scripts/benchmark.py`):**
  - *3 Multipass VMs (1 vCPU, 1 GB RAM each):* **~900–1,400 ops/s** (1 in-flight, ~4.2 ms mean latency) and **~4,800–5,800 ops/s** (8 pipelined, ~8.5 ms mean latency).
  - *3 local processes:* **~1,800 ops/s** (1 in-flight, 2.7 ms mean) and **~5,200 ops/s** (8 pipelined, 7.5 ms mean).

### Scaling Beyond the Prototype
A single Raft group holding all boards works well for 3–7 nodes, because every write still goes through one leader and a majority. To scale globally:
1. **Shard by Board:** Assign each board to its own small Raft group (3–5 nodes) using consistent hashing, with a small Raft "directory" group storing the shard map.
2. **Stateless WebSocket Gateways:** Separate browser WebSocket fan-out from Raft storage nodes so gateways can scale horizontally.
3. **Geo-Locality:** Place each board's Raft shard near its active users.

### Future Scope & Known Limitations
- **Snapshots & Log Compaction:** Currently the Raft log grows unboundedly; adding periodic board snapshots and log truncation will keep disk usage and restart recovery times constant.
- **Security:** Add TLS encryption for TCP/WebSockets and user authentication (currently designed for trusted networks).
- **Graceful Leader Step-Down:** Allow a leader to transfer leadership to a follower before removing itself.
- **Canvas Enhancements:** Infinite canvas with zoom/pan, partial stroke erasing, and richer conflict-free undo/redo.

---

## Appendix: Quick Project Reference

### Codebase Map
- `synboard/node.py` — Entry point; wires layers and starts the node
- `synboard/config.py` — CLI flags (`--id`, `--config`, `--join`, `--fsync`, etc.) and timeouts
- `synboard/raft/` — `node.py` (Raft algorithm), `log.py` (log index 1+), `storage.py` (disk WAL), `messages.py`
- `synboard/board/` — `state_machine.py` (board state + SHA-256 digest), `validation.py`
- `synboard/services/` — `operations.py`, `presence.py`, `membership.py`, `status.py`
- `synboard/api/` — `http_server.py`, `http_routes.py`, `websocket.py`, `ws_session.py`, `ws_handlers.py`
- `synboard/transport.py` — TCP JSON-lines peer transport
- `frontend/` — `index.html`, `dashboard.html`, `style.css`, `js/{main,connection,board,tools,render,geometry,sidebar,dashboard}.js`
- `scripts/` — `run_local.sh`, `cluster.sh`, `benchmark.py`
- `tests/` — **215 tests** (`166` unit, `35` integration, `14` e2e) via `python3 -m unittest discover -s tests -t .`
