# SynBoard Architecture

SynBoard is a real-time collaborative whiteboard backed by a cluster of identical Python server nodes that stay in sync using the **Raft** consensus algorithm.

---

## 1. Repository Layout

```
Sync_Board/
├── backend/                 Python 3 standard-library server node
│   ├── node.py              Entry point: wires all layers and starts the node
│   ├── config.py            CLI arguments, cluster JSON loader, Timing constants
│   ├── logging_setup.py     Terminal and node.log formatting
│   ├── transport.py         Async TCP JSON-lines transport between nodes
│   ├── api/                 HTTP/1.1 server, JSON routes, RFC 6455 WebSockets
│   ├── services/            Operations, presence, membership, status
│   ├── board/               Deterministic whiteboard state machine + validation
│   └── raft/                Raft consensus engine, 1-indexed log, disk WAL
├── frontend/                Zero-build HTML5 Canvas + CSS + ES6 JS modules
│   ├── index.html           Whiteboard UI
│   ├── dashboard.html       Live cluster monitor UI
│   └── js/                  MVC modules (board.js, render.js, tools.js) + connection.js
├── config/                  Cluster address books (local, LAN, Multipass)
└── scripts/                 run_local.sh, cluster.sh, benchmark.py
```

---

## 2. Layered Node Design (`backend/`)

Every node runs the same Python process (`python3 -m backend.node`). Dependencies flow strictly downward:

```
   Browsers (HTTP / WebSocket)
      │
┌─────▼──────────────────────────────────────────────────────────────┐
│ backend/api/          HTTP/1.1 server, static files, WS sessions   │
├────────────────────────────────────────────────────────────────────┤
│ backend/services/     operations · presence · membership · status  │
├──────────────────────────────┬─────────────────────────────────────┤
│ backend/board/               │ backend/raft/                       │
│ BoardStateMachine (SMR)      │ RaftNode, RaftLog, RaftStorage      │
├──────────────────────────────┴─────────────────────────────────────┤
│ backend/transport.py  TCP JSON-lines · disk WAL (raft_meta/log)    │
└─────▲──────────────────────────────────────────────────────────────┘
      │
  Other Nodes
```

### Layer Responsibilities
- **`backend/api/`** (`http_server.py`, `http_routes.py`, `websocket.py`, `ws_session.py`, `ws_handlers.py`):  
  Serves `frontend/` static assets, exposes JSON endpoints, upgrades `/ws` connections, and maintains one bounded send queue per browser (`ws_session.py`).
- **`backend/services/`** (`operations.py`, `presence.py`, `membership.py`, `status.py`):  
  - `OperationService`: Validates browser operations, forwards them to the Raft leader, retries uncommitted ops, and emits `applied` / `ack` / `nack`.
  - `PresenceService`: Broadcasts online users and live mouse cursors outside Raft.
  - `MembershipService`: Coordinates `--join` requests and follower removal.
  - `StatusService`: Aggregates Raft, board, transport, and latency metrics for `/api/status`.
- **`backend/board/`** (`state_machine.py`, `validation.py`):  
  - `BoardStateMachine`: Stores `boards[board_id][object_id]`, deduplicates `op_id`s (sliding window of `200,000`), and maintains a SHA-256 hash-chain `digest`.
- **`backend/raft/`** (`node.py`, `log.py`, `storage.py`, `messages.py`):  
  - `RaftNode`: Leader election, log replication, commit advancement, and membership changes.
  - `RaftStorage`: Persists `raft_meta.json` and `raft_log.jsonl`.
- **`backend/transport.py`**:  
  Maintains async TCP connections between nodes using newline-delimited JSON and bounded per-peer queues so a slow peer never blocks the node.

---

## 3. Frontend Architecture (`frontend/`)

The frontend requires no build step and follows an MVC split:
- **Model (`js/board.js`):** Holds committed objects plus the user's own pending operations (optimistic UI) and per-user undo/redo stacks.
- **View (`js/render.js`):** Renders shapes, selections, and remote cursors onto the HTML5 `<canvas>`.
- **Controller (`js/tools.js`):** Handles pointer events, drawing tools (`pen`, `eraser`, `rect`, `ellipse`, `line`, `arrow`, `text`, `select`), and keyboard shortcuts.
- **Failover (`js/connection.js`):** Connects to `/ws` on one node; if the socket closes or goes silent for `5s` (`SILENCE_LIMIT`), it automatically rotates to the next node in `nodeUrls`, fetches a fresh `welcome` snapshot, and resends unacknowledged operations.

---

## 4. End-to-End Write Path

1. **Optimistic Draw:** Browser renders the stroke immediately as pending and sends `op` (with a unique `op_id`) over `/ws`.
2. **Forwarding:** If the connected node is a follower, `OperationService` sends `ClientRequest` over TCP to `raft.leader_id`.
3. **Batch & Replicate:** The leader appends `ENTRY_COMMAND` to `raft_log.jsonl` and batches proposals from the same event-loop turn into `AppendEntries`.
4. **Majority Commit:** Once `⌊N/2⌋ + 1` nodes persist the entry, the leader advances `commit_index` and immediately broadcasts the updated `leader_commit`.
5. **Apply & Confirm:** Every node applies the entry in log order to `BoardStateMachine`, broadcasts `applied` to its browsers, and the originating node sends `ack` to the author.
