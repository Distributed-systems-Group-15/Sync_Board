# API & Wire Protocol Reference

## 1. HTTP API (`backend/api/http_routes.py`)

| Method & Path | Description |
|---|---|
| `GET /` | Serves `frontend/index.html` (whiteboard; supports `?board=<name>`). |
| `GET /dashboard` | Serves `frontend/dashboard.html` (live cluster monitor). |
| `GET /api/status` | Returns node role, `term`, `leader`, `commit_index`, `last_applied`, `log_length`, `members`, `quorum`, `digest`, peer link health, and latency/throughput metrics. |
| `GET /api/cluster` | Returns `node` ID and `nodes` list (`[{id, url}, ...]`) used by browsers for failover. |
| `GET /api/board?board=main` | Returns this node's current objects for the requested board. |
| `POST /api/cluster/remove?node=<id>` | Removes a follower node from the cluster (must be sent to the leader; leader cannot remove itself). |

---

## 2. Browser ↔ Node WebSocket (`/ws`)

All frames are JSON objects with a `"t"` message type field.

### Browser → Node
- **`hello`**: `{"t": "hello", "board": "main", "user": "<id>", "name": "<name>", "color": "<hex>"}`  
  Registers the browser session on a board.
- **`op`**: `{"t": "op", "op": {"op_id": "<id>", "kind": "add|update|delete|clear|batch", ...}}`  
  Submits a whiteboard mutation to be committed via Raft.
- **`cursor`**: `{"t": "cursor", "x": <num>, "y": <num>}`  
  Broadcasts live pointer position (bypasses Raft).
- **`ping`**: Keepalive message.

### Node → Browser
- **`welcome`**: `{"t": "welcome", "node": "<id>", "index": <last_applied>, "objects": [...], "cluster": {...}}`  
  Sent on connect with the full board snapshot and current cluster member URLs.
- **`applied`**: `{"t": "applied", "index": <idx>, "op": {...}}`  
  Sent to all browsers on that board when a Raft entry is applied.
- **`ack` / `nack`**: `{"t": "ack", "op_id": "<id>", "index": <idx>, "latency_ms": <ms>}` or `{"t": "nack", "op_id": "<id>", "reason": "<msg>"}`  
  Confirms or rejects an operation for its author.
- **`presence` / `cursor` / `status` / `cluster`**: Live user list, remote cursors, node health, and updated cluster membership.

---

## 3. Node ↔ Node TCP Protocol (`backend/transport.py`)

Messages are newline-delimited JSON objects sent over TCP (default port `9000`). The transport layer attaches `"src"` (sender node ID) and `"src_addr"`.

| Type | Direction | Key Fields | Purpose |
|---|---|---|---|
| `RequestVote` | Candidate → Peers | `term, candidate_id, last_log_index, last_log_term, pre_vote?` | Pre-vote check or formal leader election vote request. |
| `RequestVoteReply` | Peer → Candidate | `term, vote_granted, pre_vote?` | Vote response. |
| `AppendEntries` | Leader → Follower | `term, leader_id, prev_log_index, prev_log_term, entries[], leader_commit` | Log replication and heartbeats (`entries=[]`). |
| `AppendEntriesReply` | Follower → Leader | `term, success, match_index, conflict_index` | Replication ack or conflict hint. |
| `ClientRequest` | Follower → Leader | `command, hops` | Forwards a browser `op` to the Raft leader. |
| `JoinRequest` | New Node → Member → Leader | `node_id, info{host, peer_port, http_port}, hops` | Requests dynamic admission into the cluster. |
| `Presence` | Node → All (every 1s) | `users[], role, term` | Online user list and peer liveness heartbeat. |
| `Cursor` | Node → All | `cursor{user, name, color, board, x, y}` | Live cursor broadcast outside Raft. |
