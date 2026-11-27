# SynBoard

A small Miro-like whiteboard that many people can draw on at the same time.
Behind it is not one server but a **cluster of server nodes**, each on its own
machine, that keep a single shared board with the **Raft** consensus algorithm.
Any node can crash and the board keeps working.

> Distributed Systems course project 2026. The interesting part is the server
> cluster; the user interface is deliberately simple.

## Contents

1. [Try it in two minutes](#1-try-it-in-two-minutes)
2. [What it can do](#2-what-it-can-do)
3. [How it is built](#3-how-it-is-built)
4. [Where to find things in the code](#4-where-to-find-things-in-the-code)
5. [How the course requirements are met](#5-how-the-course-requirements-are-met)
6. [Messages](#6-messages)
7. [Running it](#7-running-it): local, Multipass VMs, laptops on one network
8. [Tests](#8-tests)
9. [Demo script](#9-demo-script)
10. [Performance](#10-performance)
11. [Scaling beyond the prototype](#11-scaling-beyond-the-prototype)
12. [Limitations](#12-limitations)
13. [When something goes wrong](#13-when-something-goes-wrong)

---

## 1. Try it in two minutes

You need Python 3.8 or newer and a browser. Nothing to install: the server uses
only the Python standard library, the page is plain HTML and JavaScript.

```bash
scripts/run_local.sh start     # three nodes on this machine
```

Open <http://127.0.0.1:8001/> in one window and <http://127.0.0.1:8003/> in
another and draw. Open <http://127.0.0.1:8001/dashboard> to watch the cluster.

```bash
scripts/run_local.sh crash 1   # kill a node: the others carry on, browsers switch over
scripts/run_local.sh revive 1  # it comes back and catches up
scripts/run_local.sh stop
```

---

## 2. What it can do

**Whiteboard**
- Pen, eraser, rectangle, ellipse, line, arrow and text (double-click to edit)
- Select, move, restyle and delete objects; undo and redo for your own actions
- Live cursors and a list of who is online, with the node each person is on
- Several boards: `http://<node>:8000/?board=<name>`
- Shortcuts: V select, P pen, E eraser, R rect, O ellipse, L line, A arrow, T text,
  Ctrl/Cmd+Z undo, Ctrl/Cmd+Shift+Z redo, Del delete

**Cluster**
- Three or more nodes on separate machines, talking over TCP
- Every change goes through one replicated log, so all nodes show the same board
- Works as long as a majority of the nodes is alive; a crashed node catches up when it returns
- Nodes can be added and removed while the cluster runs
- A browser moves to another node by itself when its node dies
- Every node writes what happens to `node.log`
- A live dashboard and a benchmark tool

---

## 3. How it is built

```
      Browser A              Browser B               Browser C
          │ WebSocket            │ WebSocket             │ WebSocket
          ▼                      ▼                       ▼
   ┌─────────────┐        ┌─────────────┐         ┌─────────────┐
   │ synboard-1  │◄──────►│ synboard-2  │◄───────►│ synboard-3  │
   │  follower   │  TCP   │   LEADER    │   TCP   │  follower   │
   │ board + log │        │ board + log │         │ board + log │
   └─────────────┘◄──────────────────────────────►└─────────────┘
```

All nodes run the same program. A browser may connect to any of them.

### Layers inside one node

A node is one Python process, split into layers. Each layer only uses the ones
below it.

```
   browsers
      │
┌─────▼──────────────────────────────────────────────────────────────┐
│ api/        HTTP server, WebSocket, one session per browser        │
├────────────────────────────────────────────────────────────────────┤
│ services/   operations · presence · membership · status            │
├──────────────────────────────┬─────────────────────────────────────┤
│ board/   the whiteboard      │ raft/   consensus: who leads, what  │
│          (state machine)     │         is committed, in what order │
├──────────────────────────────┴─────────────────────────────────────┤
│ transport.py   messages to the other nodes (TCP)  ·  disk (raft/)  │
└─────▲──────────────────────────────────────────────────────────────┘
      │
  other nodes
```

| Layer | Folder | Job |
|---|---|---|
| Frontend | `frontend/` | The whiteboard page and the dashboard. Runs in the browser, talks to a node over WebSocket |
| API | `synboard/api/` | Serves the web page and the JSON API, accepts WebSockets, keeps one session per browser |
| Services | `synboard/services/` | What a node does with a request: get an operation committed, track who is online, let nodes join and leave |
| Board | `synboard/board/` | The whiteboard itself. Checks operations and applies committed ones, the same way on every node |
| Raft | `synboard/raft/` | Leader election, log replication, commit, membership changes, and the files on disk |
| Transport | `synboard/transport.py` | Sends and receives messages between nodes |

`synboard/node.py` builds a node out of these parts and starts it.

### What happens when you draw a line

```
Browser ──op──► synboard-1 (follower) ──ClientRequest──► synboard-2 (leader)
                                                             │ appends it to its log, on disk
                                        ◄───AppendEntries────┤────AppendEntries───► synboard-3
                                        ───────ack──────────►◄────────ack──────────
                                                             │ a majority has it: COMMITTED
 every node applies it to its board and sends "applied" to its own browsers
 synboard-1 also sends "ack" to the browser that drew the line
```

The browser shows the line at once and marks it as pending until the ack arrives.

### The roles a node can have

- **Leader**: one per *term*. Orders all operations and sends them to the others.
  Sends a heartbeat every 250 ms.
- **Follower**: stores what the leader sends and passes browser operations on to it.
  If it hears nothing for 1.5–3 s it tries to become leader.
- **Candidate**: asking the others for votes. A majority makes it the leader.

### Architecture and patterns in one place

**Architecture.** Inside a node it is a classic *layered architecture*
(API → services → domain → infrastructure, see the picture above). Across nodes
it is *state machine replication*: every node runs the same deterministic state
machine (`board/`) and Raft makes sure they all feed it the same log.
The browser code is split the MVC way: `board.js` is the model, `render.js` the
view, `tools.js` the controller.

| Pattern | Where | Why |
|---|---|---|
| Command | Every change is an operation object (`add`, `update`, `delete`, ...) stored in the log; undo sends the opposite operation (`frontend/js/board.js`) | Operations can be ordered, replicated, replayed and undone |
| Write-ahead log | `raft/storage.py`, `raft/log.py` | Nothing is acknowledged before it is on disk, so a restart loses nothing |
| Observer (callbacks) | Raft calls `on_apply` / `on_membership_change`; the board calls `onChange`; the connection calls `onMessage` | Lower layers do not know who is listening |
| Dependency injection | `node.py` builds every part and hands each one what it needs; Raft gets its clock and storage from outside | Parts can be tested alone, with a fake clock, network or disk |
| Facade | `services/status.py` over Raft, board and transport; `RaftLog` over memory and disk | One simple view for the API; log indexes handled in one place |
| Producer–consumer queue | One send queue per peer (`transport.py`) and per browser (`api/ws_session.py`) | A slow peer or browser cannot block the node |
| Heartbeat / failure detector | Leader heartbeats in `raft/node.py`, `Presence` in `services/presence.py` | Noticing that a node is gone |
| Idempotent receiver | `op_id` check in `board/state_machine.py` | Sending an operation twice is safe, which makes retries safe |
| Optimistic UI | `frontend/js/board.js` (committed state + pending operations) | Drawing feels instant although it is confirmed by a majority |

### Why no web framework

The server side is standard library only. The HTTP part is four JSON routes, a
few static files and one WebSocket endpoint, so a framework would add an install
step on every VM and laptop without making the distributed part any simpler.
Everything web-related on the server is in `synboard/api/`; replacing it with a
framework later would not touch the other layers. The page itself lives in
`frontend/` and needs no build step: the node serves those files as they are.

---

## 4. Where to find things in the code

```
SYN_BOARD/
├── synboard/                    the server node
│   ├── node.py                  start here: builds a node and runs it
│   ├── config.py                command line, cluster file, timeouts
│   ├── logging_setup.py
│   ├── api/
│   │   ├── http_server.py       HTTP/1.1 server, static files, WebSocket upgrade
│   │   ├── http_routes.py       /api/status, /api/cluster, /api/board, /api/cluster/remove
│   │   ├── websocket.py         WebSocket protocol (server and client side)
│   │   ├── ws_session.py        one connected browser, with its own send queue
│   │   └── ws_handlers.py       hello / op / cursor / ping from a browser
│   ├── services/
│   │   ├── operations.py        browser op → leader → committed → ack
│   │   ├── presence.py          online users, cursors, which nodes are alive
│   │   ├── membership.py        joining and removing nodes
│   │   ├── status.py            what the API and the dashboard show
│   │   └── messages.py          names of the node-to-node messages
│   ├── board/
│   │   ├── validation.py        which operations are allowed into the log
│   │   └── state_machine.py     the boards, applying operations, the digest
│   ├── raft/
│   │   ├── node.py              the Raft algorithm
│   │   ├── log.py               the log (index 1 is the first entry)
│   │   ├── storage.py           term, vote and log on disk
│   │   └── messages.py          names of Raft messages and log entries
│   └── transport.py             JSON lines over TCP between nodes
├── frontend/                    the web page (plain HTML, CSS and JavaScript modules)
│   ├── index.html, dashboard.html, style.css
│   └── js/
│       ├── main.js              wires the page together
│       ├── connection.js        WebSocket to a node, failover to the next one
│       ├── board.js             committed state + own pending operations, undo/redo
│       ├── tools.js             mouse, keyboard, toolbar
│       ├── render.js            drawing on the canvas
│       ├── geometry.js          bounding boxes and hit testing
│       ├── sidebar.js           connection panel, user list, banner
│       └── dashboard.js         the cluster dashboard
├── config/                      cluster files: local, Multipass, LAN
├── scripts/
│   ├── run_local.sh             a cluster on this machine
│   ├── cluster.sh               a cluster on Multipass VMs
│   └── benchmark.py             latency, throughput, consistency check
└── tests/
    ├── unit/                    one layer at a time
    ├── integration/             a real cluster inside the test process
    └── e2e/                     real processes and a real browser
```

| If you want to see… | look at |
|---|---|
| Leader election | `raft/node.py`: `tick`, `_start_pre_vote`, `_start_election`, `_on_request_vote`, `_become_leader` |
| Log replication | `raft/node.py`: `_send_append_entries`, `_on_append_entries`, `_on_append_entries_reply` |
| When something counts as committed | `raft/node.py`: `_advance_commit_index` |
| Applying committed entries | `raft/node.py`: `_apply_committed` → `services/operations.py`: `on_entry_applied` → `board/state_machine.py`: `apply` |
| Exactly-once | `board/state_machine.py`: `apply`, `has_applied`; `raft/node.py`: `propose_command` |
| Passing an operation to the leader, retrying | `services/operations.py`: `submit`, `_send_to_leader`, `retry_loop` |
| Failure detection | `raft/node.py`: election timeout, `_majority_answered_recently`; `services/presence.py` |
| Crash recovery | `raft/storage.py`: `load`; `raft/node.py`: `_on_append_entries` (log repair) |
| Adding and removing nodes | `services/membership.py`; `raft/node.py`: `propose_membership`, `_reload_config` |
| Browser failover | `frontend/js/connection.js`; `frontend/js/board.js`: `loadSnapshot` |

---

## 5. How the course requirements are met

### a) Shared global state
The state is the content of every board: `board_id → {object_id → object}` in
`BoardStateMachine`. Every node has a full copy. It only ever changes by applying
committed log entries, so it is a function of the whole history of operations.
Each node also keeps its Raft state (term, vote, log, commit index), the users on
every node, and the operations of its own browsers that are not committed yet.

### b) Consistency and synchronisation
- **Model: strong consistency by state machine replication.** Every change is an
  entry in the Raft log. One leader gives the entries a single order, an entry is
  committed once a majority has stored it, and every node applies committed
  entries in log order. All nodes go through the same sequence of states.
- **Conflicts** (two people changing the same object) are settled by log order:
  the later entry wins. An update to an object that someone deleted is ignored,
  so deleted objects do not come back.
- **Exactly-once.** Each operation has a unique `op_id`. Browsers and nodes send
  an operation again until it is acknowledged, and the state machine skips an id
  it has already applied. That makes resending after a failover safe.
- **Proof you can see.** Every node keeps a *digest*, a SHA-256 hash chain over
  the operations it applied. Nodes at the same log index must show the same
  digest. The dashboard compares them live, `benchmark.py` after every run.
- **What a browser sees.** It gets a snapshot together with the log index it
  belongs to, then every later committed operation in order. Its own operations
  are drawn immediately and confirmed (or taken back) when the answer arrives.
- **Weaker consistency where it is enough.** Cursors and the online list do not
  go through Raft. Nodes send them to each other directly; a lost update is
  replaced by the next one. Consensus would only add latency there.

### c) Consensus
Raft decides two things:
1. **Who is the leader.** A candidate needs the votes of a majority, and a node
   only votes for a candidate whose log is at least as complete as its own, so a
   new leader always has every committed entry.
2. **What is on the board, in which order.** An entry is committed once a
   majority has it; committed entries never change.

Membership is decided the same way: the member list is a log entry, and one node
is added or removed at a time.

The implementation follows Ongaro's Raft thesis, including three safeguards that
matter outside the textbook case:
- **Pre-vote (§9.6).** Before raising its term a node asks whether it would get
  the votes. A node that is cut off, or whose firewall blocks incoming
  connections, keeps asking without ever disturbing the others.
- **Leader stickiness (§4.2.3).** A node ignores vote requests while it still
  hears from its leader.
- **Check quorum (§6.2).** A leader that gets no answer from a majority for an
  election timeout steps down instead of pretending to lead.

### d) Fault tolerance
- With N members the cluster works while ⌊N/2⌋+1 are alive: 3 nodes survive one
  crash, 5 survive two.
- **Leader crash:** a new leader is elected in about 2–4 s. Operations that were
  in flight are sent again by the node that received them and de-duplicated.
- **A browser's node crashes or freezes:** the browser connects to the next node,
  gets a fresh snapshot and resends what was not acknowledged.
- **Crash and recovery:** a node writes term, vote and log entries to disk before
  it answers. After a restart it reloads the log and the leader sends what is
  missing. A half-written last entry is detected and cut off.
- **Full disk:** a node that cannot write stops voting and acknowledging, reports
  the error in `/api/status` and on the dashboard, and resumes when writing works
  again.
- **Network split:** only the side with a majority can commit, so the two sides
  cannot diverge. The minority side notices it has no majority and has no leader.
- **Removed node:** it is sent the entry that removed it, stops taking part and
  tells its browsers to move to a remaining node.
- **Slow peers and browsers** have their own bounded queues and cannot hold up a node.

### e) Scalability
See [section 11](#11-scaling-beyond-the-prototype). The prototype grows from 3 to
4 to 5 nodes while running (`cluster.sh add 4`).

---

## 6. Messages

### Between nodes
One JSON object per line over TCP (peer port 9000). The transport adds `src`
(sender id) and `src_addr` (sender address). There are no request/response
pairs: an answer is a new message in the other direction.

| Message | From → to | Fields | Purpose |
|---|---|---|---|
| `RequestVote` | candidate → all | `term, candidate_id, last_log_index, last_log_term, pre_vote?` | Ask for a vote. With `pre_vote` it is only a question and changes nothing |
| `RequestVoteReply` | voter → candidate | `term, vote_granted, pre_vote?` | The answer |
| `AppendEntries` | leader → follower | `term, leader_id, prev_log_index, prev_log_term, entries[], leader_commit` | Replicate entries; empty = heartbeat |
| `AppendEntriesReply` | follower → leader | `term, success, match_index, conflict_index` | How far the logs match, or where they stop matching |
| `ClientRequest` | any node → leader | `command, hops` | A browser operation for the leader |
| `JoinRequest` | new node → member → leader | `node_id, info{host, peer_port, http_port}, hops` | Ask to be added |
| `Presence` | node → all, every second | `users[], role, term` | Who is connected here; also shows the node is alive |
| `Cursor` | node → all | `cursor{user, name, color, board, x, y}` | A mouse position |

A log entry is `{"term": 3, "type": "command" | "config" | "noop", "data": ...}`.

### Between browser and node (WebSocket `/ws`)

| Message | Direction | Purpose |
|---|---|---|
| `hello {board, user, name, color}` | browser → node | Join a board |
| `welcome {node, index, objects[], cluster}` | node → browser | The board at log index `index`, and the member list |
| `op {op: {op_id, kind, ...}}` | browser → node | `add`, `update`, `delete`, `clear` or `batch` |
| `applied {index, op}` | node → browser | A committed operation, in log order |
| `ack {op_id, index, latency_ms}` / `nack {op_id, reason}` | node → author | Committed, or refused |
| `cursor {x, y}` | both ways | Live cursor |
| `presence`, `status`, `cluster` | node → browser | Online users, node status, changed member list |

### HTTP API
- `GET /api/status`: role, term, leader, commit and applied index, digest, peers, metrics
- `GET /api/cluster`: members and their URLs
- `GET /api/board?board=main`: this node's copy of a board
- `POST /api/cluster/remove?node=<id>`: remove a node (send it to the leader)

---

## 7. Running it

### On one machine

```bash
scripts/run_local.sh start     # n1..n3 on http://127.0.0.1:8001 .. 8003
scripts/run_local.sh add 4     # a fourth node joins the running cluster
scripts/run_local.sh crash 2   # kill -9 node n2
scripts/run_local.sh revive 2
scripts/run_local.sh status
scripts/run_local.sh stop
scripts/run_local.sh reset     # stop and delete the data of n1..n9
```

A single node by hand: `python3 -m synboard.node --id n1 --config config/cluster.local.json`

### On Multipass VMs (one VM per node)

You need [Multipass](https://multipass.run) (`brew install --cask multipass`),
about 3 GB of free memory and 15 GB of disk.

```bash
scripts/cluster.sh setup    # create synboard-1, -2, -3 and write config/cluster.multipass.json
scripts/cluster.sh deploy   # copy the code to every VM
scripts/cluster.sh start    # start the nodes; they elect a leader
scripts/cluster.sh urls     # the addresses to open in the browser
```

Later sessions:

```bash
multipass start synboard-1 synboard-2 synboard-3   # if the VMs are stopped
scripts/cluster.sh start
scripts/cluster.sh status
```

Everything else:

```bash
scripts/cluster.sh restart           # after "deploy", to switch to the new code
scripts/cluster.sh crash synboard-2  # kill -9 a node
scripts/cluster.sh revive synboard-2 # start it again
scripts/cluster.sh add 4             # create synboard-4 and join it
scripts/cluster.sh logs              # copy every node.log into ./logs/
scripts/cluster.sh benchmark --clients 6 --ops 50
scripts/cluster.sh stop              # stop the nodes, keep the drawings
scripts/cluster.sh reset             # stop the nodes and delete their data
```

`cluster.sh` only touches VMs whose names start with `synboard-`. On a VM the
code is in `/home/ubuntu/synboard`, data and `node.log` in
`/home/ubuntu/synboard-data`, HTTP on port 8000 and node-to-node on 9000.

On macOS, Chrome needs permission under *System Settings → Privacy & Security →
Local Network* to open the VM addresses.

### On several laptops in one network

Put every laptop's address into `config/cluster.lan.json`, copy the folder to
each laptop, and start one node per laptop:

```bash
python3 -m synboard.node --id lap1 --config config/cluster.lan.json
```

Two things to check first:
- **Firewall.** Each laptop must accept incoming connections on ports 8000 and
  9000. On macOS, answer "Allow" when asked whether Python may accept incoming
  connections. A laptop that blocks them can send but not receive; the others
  log `node lapN reaches us but we cannot connect to it`.
- **Same file everywhere.** All laptops need the same member list. If the
  addresses change (a phone hotspot hands out new ones), edit the file on every
  laptop and restart the nodes; the addresses in the file win over older ones.

To add a laptop that is not in the file:

```bash
python3 -m synboard.node --id lap5 --host <its address> --peer-port 9000 --http-port 8000 \
        --join <address of any member>:9000
```

### Options of a node

| Option | Meaning |
|---|---|
| `--id` | Unique name of the node |
| `--config` | Cluster file with the initial members |
| `--host`, `--peer-port`, `--http-port` | How others reach this node (needed if it is not in the file) |
| `--join host:port ...` | Members to ask for admission |
| `--bind` | Interface to listen on (default `0.0.0.0`) |
| `--data-dir` | Where the Raft files and `node.log` go (default `data/<id>`) |
| `--fsync` | Sync every write to disk: survives a machine crash, slower |
| `--log-level` | `INFO` by default, `DEBUG` for more |

---

## 8. Tests

```bash
python3 -m unittest discover -s tests -t .      # everything, about a minute
python3 -m unittest discover -s tests/unit -t . # the fast part, a few seconds
scripts/run_local.sh test                       # same as the first line
```

No extra packages are needed. 215 tests in three groups:

| Group | What it does |
|---|---|
| `tests/unit/` (166) | One layer at a time. Raft runs against a simulated network with a clock the test controls, so elections, partitions, log repair, membership changes and full disks are tested without waiting or luck. Also storage (torn writes), the board, validation, WebSocket, HTTP server, transport. |
| `tests/integration/` (35) | Complete nodes on localhost ports inside the test process, with short timeouts, used through real WebSockets: drawing through a follower, concurrent writers, exactly-once, leader failure, restart from disk, no majority, joining and removing nodes, the HTTP API, presence. |
| `tests/e2e/` (14) | Real `python3 -m synboard.node` processes with `kill -9` and the benchmark tool, and the whiteboard page in headless Chrome: every drawing tool, two pages on different nodes, undo, failover. The browser tests are skipped if Chrome is not installed. |

---

## 9. Demo script

1. **Setup:** `multipass list` shows three VMs with three addresses.
   `scripts/cluster.sh status`: one leader, two followers, same term.
2. **Collaboration:** open the whiteboard on `synboard-1` in one window and on
   `synboard-3` in another. Draw, add shapes and text, move things, undo.
3. **Consistency:** open `/dashboard`. Every node has the same applied index and
   the same digest: "Replica consistency: identical ✓".
4. **Fault tolerance:** `scripts/cluster.sh crash <leader>`. The dashboard shows
   the node down and a new leader in a higher term. Keep drawing. A browser that
   was on the crashed node switches by itself.
5. **Recovery:** `scripts/cluster.sh revive <node>`. It returns as a follower and
   reaches the same digest. The leader stays the leader.
6. **Majority rule:** crash a second node. New drawings stay "pending". Revive a
   node and they commit. (After 30 s without a majority the browser is told the
   operation was dropped.)
7. **Growing:** `scripts/cluster.sh add 4`, then `add 5`. The majority needed
   goes from 2 to 3. The new nodes receive the whole board.
8. **Removing:** click "Remove from cluster" on a follower's card. It is marked
   "not a member" and its browsers move to another node.
9. **Performance:** `scripts/cluster.sh benchmark --clients 6 --ops 50`.
10. **Logs:** `scripts/cluster.sh logs`, then look at the election, vote and
    membership lines in `logs/synboard-*.log`.

---

## 10. Performance

Measured with `scripts/benchmark.py`. Simulated users are spread over the nodes
and each adds rectangles. **Latency** is the time from sending an operation to
receiving its ack, which is sent only after a majority committed it and the
user's node applied it. After every run the tool checks that all replicas have
the same applied index, digest and number of objects.

Three Multipass VMs (1 vCPU, 1 GB RAM each) on one MacBook, first version of the code:

| Scenario | Users × ops | In flight per user | Mean | p50 | p95 | Throughput |
|---|---|---|---|---|---|---|
| Users on the leader | 2 × 100 | 1 | 3.8 ms | 3.5 ms | 7.0 ms | |
| Users on a follower | 2 × 100 | 1 | 4.3 ms | 3.9 ms | 7.4 ms | |
| All nodes | 6 × 100 | 1 | 4.2 ms | 3.8 ms | 7.6 ms | ≈ 900–1,400 ops/s |
| Pipelined | 6 × 100 | 8 | 8.5 ms | 8.2 ms | 13.1 ms | ≈ 4,800–5,800 ops/s |
| Leader crashed (2 of 3) | 4 × 100 | 1 | 2.2 ms | 2.0 ms | 4.5 ms | ≈ 1,600 ops/s |

Current code, three processes on one MacBook (not comparable with the VM rows):

| Scenario | Users × ops | In flight per user | Mean | p50 | p95 | Throughput |
|---|---|---|---|---|---|---|
| All nodes | 6 × 50 | 1 | 2.7 ms | 2.6 ms | 4.4 ms | ≈ 1,800 ops/s |
| Pipelined | 6 × 100 | 8 | 7.5 ms | 7.4 ms | 11.7 ms | ≈ 5,200 ops/s |

**Failover:** after `kill -9` of the leader a new one is elected in about 2 s
(the election timeout is 1.5–3 s). Operations sent in that window wait and then commit.

What made the difference:
1. **Announce a commit immediately.** Followers used to learn about a commit with
   the next heartbeat (250 ms later). The leader now sends it right away.
2. **Batch per pass of the event loop.** Everything proposed in one pass goes out
   in one `AppendEntries`, without a timer. Mean latency fell from 27 ms to 4 ms.
3. **Pipelining.** With several operations in flight per user, one replication
   round carries many of them.
4. An operation sent to a follower costs one extra hop to the leader and back.
   On one host that is about 0.5 ms; between data centres it would dominate.

---

## 11. Scaling beyond the prototype

One Raft group that holds all boards is right for 3–7 nodes, not for a global
service. The design for that separates **who users talk to** from **who stores
and orders the data**:

```
                     Global DNS / load balancer
                                 │
     Gateway nodes: stateless WebSocket front ends, as many as needed
                                 │  which shard owns this board? (consistent hashing)
                                 ▼
   ┌─────────────┐   ┌─────────────┐   ┌─────────────┐         ┌─────────────┐
   │ Shard 1     │   │ Shard 2     │   │ Shard 3     │   ...   │ Shard K     │
   │ Raft group  │   │ Raft group  │   │ Raft group  │         │ Raft group  │
   │ 3–5 nodes   │   │ 3–5 nodes   │   │ 3–5 nodes   │         │ 3–5 nodes   │
   └─────────────┘   └─────────────┘   └─────────────┘         └─────────────┘
          a small Raft "directory" group stores the shard map
```

- **Shard by board.** Boards are independent, so different boards need no common
  order. Each board belongs to one Raft group. Throughput grows with the number
  of groups while each group stays small and fast. Adding nodes to a *single*
  group does not add write throughput: every write still needs a majority and
  goes through one leader.
- **Gateways** do the WebSocket fan-out. This is what "every node serves
  browsers" does in the prototype, separated from storage.
- **Geography.** A board's group can live where its users are.
- **Cursors and presence** stay outside consensus, as in the prototype.
- **Log growth.** Each group snapshots its boards and truncates the log.

The prototype shows the first step: the cluster grows from 3 to 5 nodes while
running, and commit latency barely changes because the leader contacts the
followers in parallel.

---

## 12. Limitations

- No snapshots or log compaction: the log grows for ever and restart time grows with it.
- `fsync` is off unless a node is started with `--fsync`. A killed process loses
  nothing either way; a crashed machine can.
- No authentication or encryption. Use it on a trusted network only.
- Undo is per user and sends the opposite operation. If someone else changed the
  object in between, undo restores your previous version of it.
- The eraser removes whole objects.
- The canvas has a fixed size, no zoom or pan.
- A leader cannot remove itself from the cluster.
- A node that was removed while it was switched off does not know. It keeps
  asking for votes (harmlessly, see pre-vote) until it is started again with `--join`.

---

## 13. When something goes wrong

| What you see | Likely cause | What to do |
|---|---|---|
| Dashboard shows "Disk: No space left on device", a node stops following | The VM's disk is full (Ubuntu's automatic updates fill the small disks) | `multipass exec synboard-N -- sudo apt-get clean`. The node resumes by itself |
| `node X reaches us but we cannot connect to it` in `node.log`; "Links: X UNREACHABLE" on the dashboard | X's firewall blocks incoming connections | Allow Python through the firewall on X |
| No leader, "election in progress" for ever | Fewer than a majority of the *members* are reachable | Check `members` in `scripts/cluster.sh status`; start the missing nodes |
| Nodes do not find each other after a reboot | The addresses changed | `scripts/cluster.sh setup`, `deploy`, `restart` (laptops: update the cluster file everywhere) |
| A node refuses to start: `raft_meta.json is damaged` | The machine crashed while writing without `--fsync` | Delete that node's data directory; it copies the log from the leader |
| `cannot start node ...: Address already in use` | The node is already running | `scripts/cluster.sh status`, or stop the old process |
| Drawings vanish with "Operation rejected: timed out" | No majority for 30 s | Bring a node back; draw again |

---

### AI usage

An AI assistant (Claude) was used as a helper during development: for parts of
the implementation, for refactoring, for tests and for this README.

The decisions are the team's. What to build, the architecture, the choice of
Raft and how the system should behave were decided by the team members, and
AI-assisted code and text were reviewed and approved by the team before they
were kept. The team is responsible for the result and can explain how it works.

As the course requires, the prompts and the parts that were AI-assisted are
documented in the AI-usage section of the final report.
