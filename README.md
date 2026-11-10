# SynBoard: a distributed real-time collaborative whiteboard

SynBoard is a small Miro-like whiteboard. Many users can draw on the same board at the same time. On the server side it is a **cluster of whiteboard nodes**. Each node runs on its own machine with its own IP address. The nodes keep one shared board state using the **Raft** consensus algorithm.

> Distributed Systems course project 2026. The grading focuses on the distribution features, so the user interface is kept simple and most of the work is in the server cluster.

---

## Contents

0. [What you need and how to run the project](#0-what-you-need-and-how-to-run-the-project)
1. [Features](#1-features)
2. [Architecture](#2-architecture)
3. [How the course requirements are met (a–e)](#3-how-the-course-requirements-are-met)
4. [Communication protocol (messages)](#4-communication-protocol)
5. [Project structure: where things are in the code](#5-project-structure)
6. [Running on Multipass VMs (the real 3-node deployment)](#6-running-on-multipass-vms)
7. [Running locally (development)](#7-running-locally-development)
8. [Demo script](#8-demo-script)
9. [Performance evaluation](#9-performance-evaluation)
10. [Scalability: the large-scale design](#10-scalability-the-large-scale-design)
11. [Limitations and possible improvements](#11-limitations-and-possible-improvements)

---

## 0. What you need and how to run the project

### What you need on your computer

| What | Why | How to check / get it |
|---|---|---|
| **macOS** (tested on macOS 26) | The scripts were written and tested on macOS. Linux works the same way. On Windows, use WSL. | - |
| **Multipass** (we used version **1.17.0**) | Creates the 3 virtual machines (one per node) | Check: `multipass version`. Install from [multipass.run](https://multipass.run) or `brew install --cask multipass` |
| **Python 3.8 or newer** | Used by the scripts and the benchmark on your computer | Check: `python3 --version` |
| **Terminal** with `bash` and `curl` | To run the commands | Already on every Mac |
| **A web browser** (Google Chrome) | For the whiteboard and the dashboard | On macOS, allow Chrome in **System Settings → Privacy & Security → Local Network**, then restart Chrome |
| **About 3 GB free memory and 15 GB free disk** | Each VM uses 1 GB memory and up to 5 GB disk | - |
| **Internet (first time only)** | Multipass downloads the Ubuntu image once | - |

Nothing else needs to be installed: no database, no Docker and no extra Python packages. The VMs already have Python 3, and the code only uses the Python standard library.

### First time (sets everything up, about 5–10 minutes)

```bash
cd ~/Desktop/SYN_BOARD
scripts/cluster.sh setup    # create the VMs synboard-1, -2, -3 and save their IPs in config/cluster.multipass.json
scripts/cluster.sh deploy   # copy the code to every VM
scripts/cluster.sh start    # start the nodes; they elect a leader by themselves
scripts/cluster.sh urls     # print the addresses to open in the browser
```

If a script says "permission denied", run `chmod +x scripts/*.sh` once.

### Every next time (about 10 seconds)

```bash
cd ~/Desktop/SYN_BOARD
multipass start synboard-1 synboard-2 synboard-3   # only if the VMs are stopped (e.g. after restarting the Mac)
scripts/cluster.sh start                          # start the nodes (already running ones are skipped)
scripts/cluster.sh status                         # one leader, two followers, same applied index and digest
```

Then open in Chrome (your IPs may differ; `scripts/cluster.sh urls` prints the right ones):
- Whiteboards: `http://192.168.252.4:8000/`, `http://192.168.252.5:8000/`, `http://192.168.252.6:8000/`
- Dashboard: `http://192.168.252.4:8000/dashboard`

### Stopping

```bash
scripts/cluster.sh stop                            # stop the nodes (drawings are kept)
multipass stop synboard-1 synboard-2 synboard-3    # also stop the VMs to free memory
```

More commands are listed in [section 6](#6-running-on-multipass-vms).

---

## 1. Features

**Whiteboard (client)**
- Freehand pen, eraser (removes the objects it touches), rectangle, circle/ellipse, line and arrow
- Text: click to add it, double-click to edit it, with a font size and bold option
- Select tool: click an object, drag to move it, press Del to delete it
- Changing the colour, stroke width, font size or fill while an object is selected restyles that object
- Undo and redo for your own actions (Ctrl/Cmd+Z, Ctrl/Cmd+Shift+Z), and Clear board
- Live cursors and an online-users list showing which node each user is connected to
- Several boards: `http://<node>:8000/?board=<name>`
- Keyboard shortcuts: V select, P pen, E eraser, R rect, O circle, L line, A arrow, T text

**Distribution (server cluster)**
- 3 or more server nodes on separate VMs, talking over TCP (JSON messages)
- Raft leader election, log replication and majority commit
- Strongly consistent board state: every operation goes through one global order
- Fault tolerance: the cluster keeps working while a majority of nodes is alive. Crashed nodes restart and catch up from the leader.
- Persistent state: each node stores its Raft log on disk and recovers it after a crash
- Nodes can be added and removed while the cluster is running (Raft membership change)
- Browsers switch to another node automatically when their node dies
- Every node logs every important event to a file (`node.log`)
- Live cluster dashboard and a benchmark tool for measuring latency, throughput and consistency

Only the Python 3.8+ standard library is used, so nothing needs installing on the VMs. The browser part is plain HTML, CSS and JavaScript.

---

## 2. Architecture

### Prototype (what runs in the demo)

```
        Browser A            Browser B             Browser C
     (any computer)       (any computer)        (any computer)
           │ WebSocket           │ WebSocket            │ WebSocket
           ▼                     ▼                      ▼
 ┌──────────────────┐  ┌──────────────────┐   ┌──────────────────┐
 │   synboard-1     │  │   synboard-2     │   │   synboard-3     │
 │ 192.168.252.4    │  │ 192.168.252.5    │   │ 192.168.252.6    │
 │                  │  │    (LEADER)      │   │                  │
 │ HTTP/WS  :8000   │  │ HTTP/WS  :8000   │   │ HTTP/WS  :8000   │
 │ Raft     :9000 ◄─┼──┼─► Raft    :9000 ◄┼───┼─► Raft    :9000  │
 │ Board state      │  │ Board state      │   │ Board state      │
 │ Raft log (disk)  │  │ Raft log (disk)  │   │ Raft log (disk)  │
 └──────────────────┘  └──────────────────┘   └──────────────────┘
          ▲                    ▲  ▲                      ▲
          └─────── TCP mesh: every node talks to every other node ─┘
     AppendEntries / RequestVote / ClientRequest / Presence / Cursor / JoinRequest
```

Each server node is a single Python asyncio process. It is made of these parts:

| Part | File | Responsibility |
|---|---|---|
| HTTP / WebSocket server | `synboard/web.py`, `synboard/websocket.py` | Serves the web app and the JSON API, and accepts browser WebSockets |
| Client sessions | `synboard/clients.py` | Gives each browser its own outgoing queue, so a slow browser never blocks the node |
| Node logic | `synboard/node.py` | Forwards browser operations to the leader, pushes committed operations to browsers, and handles presence, cursors and joins |
| Raft consensus | `synboard/raft.py` | Leader election, log replication, commit, membership changes |
| Persistent storage | `synboard/storage.py` | Stores `currentTerm`, `votedFor` and the log on disk |
| State machine | `synboard/state_machine.py` | Applies committed operations to the boards in log order; produces the consistency digest |
| Peer transport | `synboard/transport.py` | Node-to-node JSON-lines over TCP, with reconnects |

### Node roles

All server nodes run the same code. Raft gives each node one of three roles:

- **Leader**: exactly one per *term*. It orders all operations, replicates them and decides when they are committed. It sends heartbeats every 250 ms.
- **Follower**: stores the leader's log entries and applies committed ones. It forwards browser operations to the leader. It becomes a candidate if it hears no heartbeat for 1.5–3 s (the timeout is randomised).
- **Candidate**: asks the other nodes for votes. It becomes leader when a majority votes for it.

Every node also serves browsers, whatever its role. A browser can connect to any node, and its operations are forwarded to the leader.

The **browser** is a thin client with one communication partner, so it is not counted as a node.

### Phases of the system

1. **Bootstrap:** the initial nodes start from the same `config/cluster.multipass.json`. They elect a leader, and the leader appends a `noop` entry.
2. **Normal operation:** browsers send operations. The leader replicates them, a majority commits them, every node applies them, and every node pushes them to its own browsers.
3. **Leader failure:** followers stop receiving heartbeats. A new election starts and a new leader is chosen, usually within 2–4 s. Operations that were not committed yet are re-sent automatically (they are de-duplicated).
4. **Node recovery:** a restarted node loads its log from disk. The leader then sends it the entries it missed.
5. **Membership change:** a new node asks to join. The leader appends a `config` log entry, and the new node receives the whole log. Removing a node works the same way.

---

## 3. How the course requirements are met

### a) Shared, global state
The global state is the content of every board: a map `board_id → {object_id → object}` held in `BoardStateMachine` (`synboard/state_machine.py`). Every node holds a full replica. The state is built only by applying the committed Raft log, so each node's state depends on the whole history of operations. Each node also keeps Raft state (term, vote, log, commit index), a list of the users connected to every node, and the pending operations of its own browsers.

### b) Consistency and synchronisation
- **Model:** strong consistency, implemented as *state machine replication*. All write operations go through the Raft log, and one leader puts them in a single global order. An operation is committed only when it is stored on a majority. Every node applies committed entries strictly in log order, so all replicas pass through exactly the same sequence of states.
  - Code: `RaftNode._advance_commit_index` and `RaftNode._apply_committed` in `raft.py`; `SynBoardNode.on_entry_applied` in `node.py`.
- **Conflicts** (two users editing the same object at the same time) are resolved by log order: the later entry wins. An `update` for an object that someone else deleted is ignored, so deleted objects are never brought back (`_apply_op`).
- **Exactly-once:** each operation has a unique `op_id`. Browsers and nodes retry until they get an `ack`, and the state machine skips duplicates. This makes retries after a failover safe (`BoardStateMachine.apply`, `_submit_client_op`).
- **Visible proof:** each node keeps a *digest*, a SHA-256 hash chain over every applied operation. Nodes that have applied the same index must show the same digest. The dashboard checks this live, and `benchmark.py` checks it after every run.
- **Browser view:** a browser gets a snapshot together with the log index it represents. After that it receives every later committed operation, with no gaps, so it sees the same state sequence as the servers. It also applies its own operations straight away (optimistic UI) so drawing feels instant; the server's order then confirms them.
- **Weaker consistency where it is enough:** cursor positions and the online-users list are *not* sent through Raft. They are sent directly between nodes (best effort, eventually consistent), because losing one cursor update does no harm and consensus would only add latency. This is a deliberate choice of consistency level for each kind of data.

### c) Consensus
Raft is used for two shared decisions:
1. **Who is the leader:** leader election with terms and majority votes (`_start_election`, `_on_request_vote`, `_on_request_vote_reply`). A node only votes for a candidate whose log is at least as up to date as its own. This guarantees the new leader has every committed entry.
2. **What happens to the board, and in which order:** each log entry is committed only once a majority has accepted it (`_advance_commit_index`). The order of committed entries is final.

Cluster membership is also agreed through consensus: membership is a `config` log entry, and only one node is added or removed at a time (`propose_membership`).

### d) Fault tolerance
- With N members, the cluster works as long as ⌊N/2⌋+1 nodes are alive: 3 nodes tolerate 1 crash, and 5 nodes tolerate 2.
- **Leader crash:** a new leader is elected automatically. Uncommitted browser operations are re-sent by the node that received them (`_retry_loop`) and de-duplicated.
- **Browser's node crashes:** the browser reconnects to the next node in the cluster list, receives a fresh snapshot, and re-sends any unacknowledged operations (`connect()` / `onclose` in `static/app.js`).
- **Crash and recovery:** Raft state is written to disk before a node replies (`storage.py`). A restarted node reloads its log, and the leader fills in what it missed using the log-matching check and fast backtracking (`conflict_index`).
- **Failure detection:** heartbeats (Raft) plus 1 Hz `Presence` messages between nodes. A node silent for more than 3.5 s is logged as *suspected DOWN* and disappears from "Alive" in the UI.
- **Network problems:** if the network splits, only the side with a majority can commit, so the two sides can never diverge. A node that has been removed, or cut off on its own, cannot disturb a healthy cluster: nodes ignore vote requests while they still hear from a live leader (Raft thesis §4.2.3).
- **Slow peers and slow browsers** have their own bounded queues, so they can never block the node.

### e) Scalability
This is discussed in [section 10](#10-scalability-the-large-scale-design). The prototype shows the cluster growing from 3 to 4 to 5 nodes while it runs (`cluster.sh add 4`).

---

## 4. Communication protocol

Node-to-node messages are JSON objects, one per line, sent over TCP to the peer port (9000). The transport adds `src` (sender id) and `src_addr` (sender address) to every message. Communication is one-way and asynchronous: each reply is a new message in the opposite direction.

### Raft messages (`synboard/raft.py`)

| Message | Direction | Fields | Purpose |
|---|---|---|---|
| `RequestVote` | candidate → all | `term, candidate_id, last_log_index, last_log_term` | Ask for a vote in a leader election |
| `RequestVoteReply` | voter → candidate | `term, vote_granted` | The vote |
| `AppendEntries` | leader → each follower | `term, leader_id, prev_log_index, prev_log_term, entries[], leader_commit` | Replicate log entries; with no entries it is the heartbeat |
| `AppendEntriesReply` | follower → leader | `term, success, match_index, conflict_index` | Report how much of the log matches, or where it conflicts |

Log entry: `{"term": 3, "type": "command" | "config" | "noop", "data": ...}`

### SynBoard node messages (`synboard/node.py`)

| Message | Direction | Fields | Purpose |
|---|---|---|---|
| `ClientRequest` | follower → leader | `command, hops` | Forward a browser operation to the leader |
| `JoinRequest` | new node → any node → leader | `node_id, info{host, peer_port, http_port}, hops` | Ask to be added to the cluster |
| `Presence` | node → all (1 Hz) | `users[], role, term` | Users connected to this node; also serves as a liveness signal |
| `Cursor` | node → all | `cursor{user, name, color, board, x, y}` | Relay a cursor position (best effort) |

### Browser ↔ node messages (WebSocket `/ws`)

| Message | Direction | Purpose |
|---|---|---|
| `hello {board, user, name, color}` | browser → node | Join a board |
| `welcome {node, index, objects[], cluster}` | node → browser | Snapshot of the board at log index `index`, plus the cluster member list |
| `op {op: {op_id, kind, ...}}` | browser → node | A board operation (`add`, `update`, `delete`, `clear`, `batch`) |
| `applied {index, op}` | node → browser | A committed operation, in log order |
| `ack {op_id, index, latency_ms}` / `nack {op_id, reason}` | node → author | The operation was committed (or rejected) |
| `cursor {...}` | both ways | Live cursor |
| `presence {users[]}` / `status {...}` / `cluster {...}` | node → browser | Online users, node and Raft status, membership changes |

### Life of one pen stroke

```
Browser ──op──► synboard-1 (follower) ──ClientRequest──► synboard-2 (leader)
                                                            │ append to log, write to disk
                                       ◄──AppendEntries─────┤──AppendEntries──► synboard-3
                                       ──AppendEntriesReply─►◄─AppendEntriesReply─
                                                            │ majority stored it → COMMITTED
                                       ◄──AppendEntries(leader_commit)──────────► (sent at once)
 every node: apply to the board state → "applied" to its own browsers
 synboard-1: "ack" (with latency) to the author
```

### HTTP API (for the dashboard, debugging and evaluation)
- `GET /api/status`: role, term, leader, commit and applied index, digest, peers, metrics
- `GET /api/cluster`: members and their URLs (browsers use this for failover)
- `GET /api/board?board=main`: this node's copy of a board
- `POST /api/cluster/remove?node=<id>`: remove a node (send this to the leader)

---

## 5. Project structure

```
SYN_BOARD/
├── README.md
├── synboard/                  server node (Python, standard library only)
│   ├── node.py                entry point and node logic (forwarding, presence, joins, status)
│   ├── raft.py                Raft: election, replication, commit, membership
│   ├── state_machine.py       replicated board state, op validation, digest
│   ├── storage.py             persistent term, vote and log
│   ├── transport.py           node-to-node TCP messaging
│   ├── web.py                 HTTP server and JSON API
│   ├── websocket.py           RFC 6455 WebSocket (server and client)
│   ├── clients.py             browser sessions
│   └── logging_setup.py       event logging to console and node.log
├── static/
│   ├── index.html, style.css  whiteboard UI
│   ├── app.js                 whiteboard client (tools, undo/redo, failover)
│   └── dashboard.html         live cluster dashboard
├── config/
│   ├── cluster.local.json     3 nodes on 127.0.0.1 (development)
│   └── cluster.multipass.json 3 Multipass VMs (written by cluster.sh setup)
└── scripts/
    ├── cluster.sh             create, deploy, start, crash, revive and add nodes on Multipass VMs
    ├── run_local.sh           the same on one machine (development only)
    └── benchmark.py           latency, throughput and consistency measurement
```

Where to find each concept in the code:

| Concept | Location |
|---|---|
| Leader election | `raft.py`: `_tick`, `_start_election`, `_on_request_vote`, `_on_request_vote_reply`, `_become_leader` |
| Log replication | `raft.py`: `_send_append_entries`, `_on_append_entries`, `_on_append_entries_reply` |
| Commit rule (majority, current term) | `raft.py`: `_advance_commit_index` |
| Applying to state (consistency) | `raft.py`: `_apply_committed` → `node.py`: `on_entry_applied` → `state_machine.py`: `apply` |
| Exactly-once / de-duplication | `state_machine.py`: `apply`, `has_applied`; `raft.py`: `propose_command` |
| Forwarding to the leader and retry | `node.py`: `_submit_client_op`, `_forward_to_leader`, `_retry_loop` |
| Failure detection | `raft.py`: election timeout; `node.py`: `_presence_loop` |
| Crash recovery | `storage.py`; `raft.py`: `__init__` (load), `conflict_index` backtracking |
| Adding and removing nodes | `node.py`: `_join_loop`, `_on_join_request`, `remove_member`; `raft.py`: `propose_membership`, `_recompute_config` |
| Browser failover | `static/app.js`: `connect`, `handleServerMessage('welcome')` |
| Event logging | `logging_setup.py`; every `self.log.info(...)` call |

---

## 6. Running on Multipass VMs

The course requires each node on its own (virtual) machine with its own IP. This project uses **three dedicated Multipass VMs**: `synboard-1`, `synboard-2` and `synboard-3`. `scripts/cluster.sh` only touches VMs whose names start with `synboard-`, so other VMs (for example the exercise VMs `vm1` and `vm2`) are never changed.

The VMs are not containers. No Docker is used: each VM is a full Ubuntu 26.04 virtual machine with its own IP on the Multipass network, and the node runs as a normal Python process inside it.

Run all commands from the `SYN_BOARD` folder.

```bash
# 1. Create the 3 VMs (skipped if they exist) and write config/cluster.multipass.json with their IPs
scripts/cluster.sh setup

# 2. Copy the code to every synboard VM (into /home/ubuntu/synboard)
scripts/cluster.sh deploy

# 3. Start the nodes. A leader is elected within a few seconds.
scripts/cluster.sh start

# 4. Print the URLs to open in your browser
scripts/cluster.sh urls
```

Then open, for example, `http://192.168.252.4:8000/` (the whiteboard) and `http://192.168.252.4:8000/dashboard` (the cluster view).

Other commands:

```bash
scripts/cluster.sh list              # only the synboard VMs (name, state, IP)
scripts/cluster.sh status            # role / term / leader / applied index / digest of each node
scripts/cluster.sh crash synboard-2  # kill -9 a node (simulated crash)
scripts/cluster.sh revive synboard-2 # restart it; it catches up from the leader
scripts/cluster.sh add 4             # create VM synboard-4 and JOIN it to the running cluster
scripts/cluster.sh add 5             # ...and a 5th node
scripts/cluster.sh logs              # copy every node's node.log into ./logs/
scripts/cluster.sh benchmark --clients 6 --ops 50
scripts/cluster.sh stop              # stop the node processes (the VMs keep running)
scripts/cluster.sh reset             # stop the nodes and wipe their data (empty board)
```

On each VM:
- the code is in `/home/ubuntu/synboard`
- data and logs are in `/home/ubuntu/synboard-data/` (`node.log`, `raft_log.jsonl`, `raft_meta.json`)
- ports are HTTP 8000 and peer 9000

To stop the VMs completely: `multipass stop synboard-1 synboard-2 synboard-3`. To start them again: `multipass start ...`, then `scripts/cluster.sh start`. VM IPs can change after a host reboot; if that happens, run `setup`, `deploy` and `start` again.

**University machines (svm-11*.cs.helsinki.fi):** the code needs only `python3`. Copy the folder, write a config with the three hostnames or IPs, and start one node per machine:
`python3 -m synboard.node --id svm1 --config config/cluster.svm.json`

---

## 7. Running locally (development)

```bash
scripts/run_local.sh start     # n1..n3 on http://127.0.0.1:8001 .. 8003
scripts/run_local.sh add 4     # a 4th node joins at runtime
scripts/run_local.sh crash 2   # kill node n2
scripts/run_local.sh revive 2
scripts/run_local.sh status
scripts/run_local.sh reset     # stop all nodes and wipe ./data
```

You can also start a single node by hand: `python3 -m synboard.node --id n1 --config config/cluster.local.json`.

---

## 8. Demo script

A suggested order for the 5-minute video or the live demo:

1. **Setup:** run `multipass list` to show 3 VMs with 3 IPs. Run `scripts/cluster.sh status`: one leader, two followers, the same term.
2. **Collaboration:** open the whiteboard on `synboard-1` in one browser window and on `synboard-3` in another. Draw, add shapes and text, move objects, undo and redo. Both windows update, and the user list shows each user's node.
3. **Consistency:** open `/dashboard`. Every node has the same `applied` index and the same **digest**, and the dashboard shows "Replica consistency: identical ✓".
4. **Consensus and fault tolerance:** run `scripts/cluster.sh crash <leader>`. On the dashboard, the leader card goes DOWN, and a new leader is elected in a higher term. Keep drawing: it still works with 2 of 3 nodes. A browser that was connected to the crashed node fails over by itself (the banner appears, then it reconnects).
5. **Recovery:** run `scripts/cluster.sh revive <node>`. It comes back as a follower and catches up to the same digest.
6. **Majority rule:** crash a second node. Writes now stay "pending" because there is no majority, and they commit as soon as a node is revived.
7. **Scaling:** run `scripts/cluster.sh add 4` and `add 5`. The dashboard shows 4, then 5 members, and the majority needed grows from 2 to 3. The new nodes receive the whole board history.
8. **Performance:** run `scripts/cluster.sh benchmark --clients 6 --ops 50` and show the latency and throughput results and the consistency check.
9. **Logs:** run `scripts/cluster.sh logs` and show the election, vote, commit and membership events in `logs/synboard-*.log`.

---

## 9. Performance evaluation

Measured with `scripts/benchmark.py` (`scripts/cluster.sh benchmark ...`). Simulated users were spread evenly over the nodes, and each user added 100 rectangles. **Latency** is the time from sending an operation until its `ack` arrives. The ack is sent only after a majority has committed the operation and the user's own node has applied it. After every run the tool checks that all replicas have the same applied index, the same digest and the same number of objects.

Hardware: 3 Multipass VMs (1 vCPU, 1 GB RAM each, Ubuntu 26.04) on one MacBook.

| Scenario (3 VMs) | Users × ops | In flight per user | Mean | p50 | p95 | Throughput | Replicas identical |
|---|---|---|---|---|---|---|---|
| Normal, users on the leader | 2 × 100 | 1 | 3.8 ms | 3.5 ms | 7.0 ms | | ✓ |
| Normal, users on a follower (synboard-1) | 2 × 100 | 1 | 4.3 ms | 3.9 ms | 7.4 ms | | ✓ |
| Normal, users on a follower (synboard-3) | 2 × 100 | 1 | 4.4 ms | 4.0 ms | 8.8 ms | | ✓ |
| Normal, all users | 6 × 100 | 1 | 4.2 ms | 3.8 ms | 7.6 ms | ≈ 900–1,400 ops/s | ✓ |
| Normal, pipelined | 6 × 100 | 8 | 8.5 ms | 8.2 ms | 13.1 ms | ≈ 4,800–5,800 ops/s | ✓ |
| Leader crashed (2 of 3 alive) | 4 × 100 | 1 | 2.2 ms | 2.0 ms | 4.5 ms | ≈ 1,600 ops/s | ✓ |

**Failover time:** after `kill -9` of the leader, a new leader was elected after **1.8 s**. The election timeout is 1.5–3 s, and writes made during that window wait and then commit. A restarted node caught up 1,000 missed entries within the 4 s check interval.

What the numbers show, and the optimisations made:
1. **Push the commit index straight away.** At first, followers learned about a new commit only from the next heartbeat (every 250 ms), so operations sent through a follower took about 265 ms. The leader now sends `AppendEntries` as soon as the commit index advances. Follower latency fell to about 14 ms (measured on one machine).
2. **Batch per event-loop pass.** At first, proposals were batched with a 5 ms timer, which added 2 × 5 ms to every commit (27 ms mean on the VMs). Now everything proposed in one pass of the event loop goes out in a single `AppendEntries`. Mean latency fell from **27 ms to 4 ms**, and unbatched throughput rose from about 180 to about 1,000+ ops/s.
3. **Pipelining:** with 8 operations in flight per user, batching combines many operations into one replication round, and throughput rises to about 5,000 ops/s.
4. **Follower vs leader:** an operation sent to a follower takes one extra hop to the leader and one back, which costs about 0.5 ms here (the VMs share one host). Across real data centres this hop would dominate, which is why the large-scale design places a board's Raft group near its users.
5. With the leader down, the 2 remaining nodes still have a majority, and commits are even slightly faster because there is one fewer follower to replicate to.

Further improvements that are possible:
- Snapshots and log compaction, for faster restarts and faster catch-up of new nodes
- Group commit with `fsync` for durability at low cost
- Binary or delta-encoded cursor updates
- Serving read-only viewers from followers or gateways
- Sharding boards across several Raft groups for write throughput (section 10)

---

## 10. Scalability: the large-scale design

The prototype is one Raft group that replicates all boards. That is right for 3–7 nodes but not for a global service. The planned large-scale design separates **who users talk to** from **who stores and orders the data**:

```
                      Global DNS / anycast load balancer
                                     │
          ┌──────────────────────────┼──────────────────────────┐
     Gateway nodes (stateless WebSocket front ends, 10s–100s; scale out freely)
          │   look up which shard owns a board (consistent hashing on board_id)
          ▼
   ┌─────────────┐   ┌─────────────┐   ┌─────────────┐        ┌─────────────┐
   │ Shard 1     │   │ Shard 2     │   │ Shard 3     │  ...   │ Shard K     │
   │ Raft group  │   │ Raft group  │   │ Raft group  │        │ Raft group  │
   │ 3–5 nodes   │   │ 3–5 nodes   │   │ 3–5 nodes   │        │ 3–5 nodes   │
   │ boards A..F │   │ boards G..M │   │ boards N..T │        │             │
   └─────────────┘   └─────────────┘   └─────────────┘        └─────────────┘
           ▲ a small Raft "directory" group stores the shard map (like Chubby / etcd)
```

- **Sharding by board.** Boards are independent, so different boards never need a shared order. Each board belongs to one Raft group, and boards are assigned to groups by consistent hashing. Total throughput grows linearly with the number of groups, while each group stays small (3–5 nodes) so commits stay fast. Adding more nodes to a *single* Raft group does **not** add write throughput: every write must reach a majority, and the leader is the bottleneck. That is why the design scales by adding groups.
- **Gateways.** WebSocket fan-out to millions of browsers is done by stateless gateway nodes. They subscribe to the committed operations of the boards their users have open. This is the same pattern as the prototype's "every node serves browsers", but separated from storage.
- **Geography.** A board's group can be placed in the region where its users are, to keep latency low. Read-only viewers can be served by followers or gateways with bounded staleness.
- **Ephemeral data** (cursors, presence) never touches the consensus layer. It is relayed directly by the gateways, as in the prototype.
- **Log growth.** Each group snapshots its board state and truncates its log, so restarting or adding a node does not replay the full history.
- **Membership.** Nodes are added and removed with Raft membership changes, which the prototype already supports. Shards are moved by changing the directory group's shard map.

**What the prototype shows:** the cluster grows from 3 to 4 to 5 nodes while it runs. Each new node receives the full state and takes part in the majority. Commit latency barely changes (measured on one machine: 11.5 ms mean with 3 nodes, 12.3 ms with 5 nodes, before optimisation 2 in section 9), because the leader contacts followers in parallel.

**What limits the prototype:** there is one leader per cluster, the whole log is kept in memory and on disk with no compaction, and every node relays cursor updates to every other node. With N nodes that is N² messages, which is fine for a few nodes but is exactly what the gateway design avoids.

---

## 11. Limitations and possible improvements

- No log compaction or snapshots: the log grows forever. This is fine for a demo, but restart time grows with the history.
- `fsync` is off by default to make the demo fast. Set `RaftStorage(fsync=True)` for real durability.
- No authentication or encryption. Only use the system on a trusted network such as the VMs.
- Undo is per user and works by sending the opposite operation. If another user edited the same object in between, undo restores your previous version of that object.
- The eraser removes whole objects; it does not erase pixel by pixel.
- The canvas has a fixed size with no zoom or pan.
- Time to elect a new leader is 1.5–3 s (the election timeout), chosen to stay safe on slow VMs.

---

### AI usage

The course requires all AI use to be documented in the final report. Parts of this project, including code and this README, were produced with the help of an AI assistant (Claude). Record your prompts and which parts were AI-assisted in the report's AI-usage section. Make sure every team member understands, checks and can justify the design decisions: the course rules say AI may act only as a consultant and must not make decisions for you.
