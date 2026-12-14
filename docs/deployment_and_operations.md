# Deployment & Operations Guide

## 1. Local Multi-Process Cluster (`scripts/run_local.sh`)

Runs up to 9 nodes on `127.0.0.1` using [config/cluster.local.json](file:///home/pushan/Projects/DS/Sync_Board/config/cluster.local.json) (HTTP `8001–8003`, peer `9001–9003`):

```bash
scripts/run_local.sh start      # Start n1..n3
scripts/run_local.sh status     # Show role, term, leader, applied index, digest, members
scripts/run_local.sh add 4      # Start n4 (8004/9004) and --join the cluster
scripts/run_local.sh crash 2    # Simulate sudden crash (kill -9)
scripts/run_local.sh revive 2   # Restart crashed node
scripts/run_local.sh restart 2  # Graceful stop + start (rejoins removed nodes)
scripts/run_local.sh stop       # Stop all local nodes (keeps data/)
scripts/run_local.sh reset      # Stop all nodes and wipe data/n1..n9
```

---

## 2. Multi-Laptop LAN Setup (`config/cluster.lan.json`)

### Option A: Shared Initial Cluster File
Put all initial nodes in [config/cluster.lan.json](file:///home/pushan/Projects/DS/Sync_Board/config/cluster.lan.json) and start each machine with its matching `--id`:
```bash
python3 -m backend.node --id lap4 --config config/cluster.lan.json
```

### Option B: Dynamic Join (`--join`)
If a cluster is already running (e.g. `lap4` at `172.20.10.5:9000`), a new machine on the same network does **not** need to be added to `cluster.lan.json`:
```bash
python3 -m backend.node \
  --id lap3 \
  --host 172.20.10.3 \
  --peer-port 9000 \
  --http-port 8000 \
  --join 172.20.10.5:9000
```

### Firewall Requirements
Every node must allow incoming TCP traffic on its `http_port` (`8000`) and `peer_port` (`9000`):
- **firewalld (Fedora/Arch/RHEL):** `sudo firewall-cmd --add-port=8000/tcp --add-port=9000/tcp`
- **ufw (Ubuntu/Debian):** `sudo ufw allow 8000/tcp && sudo ufw allow 9000/tcp`

---

## 3. Multipass VMs (`scripts/cluster.sh`)

```bash
scripts/cluster.sh setup       # Create synboard-1..3 VMs & config/cluster.multipass.json
scripts/cluster.sh deploy      # Copy code to VMs
scripts/cluster.sh start       # Start nodes on all VMs
scripts/cluster.sh urls        # Print browser URLs
scripts/cluster.sh add 4       # Add a 4th VM to the running cluster
scripts/cluster.sh crash synboard-2
scripts/cluster.sh revive synboard-2
scripts/cluster.sh benchmark --clients 6 --ops 50
scripts/cluster.sh logs        # Fetch node.log files into ./logs/
```

---

## 4. Benchmarking (`scripts/benchmark.py`)

Simulates concurrent WebSocket clients drawing rectangles, measures end-to-end ack latency (`mean`, `p50`, `p95`) and throughput (`ops/s`), and verifies that all nodes end with the identical `last_applied`, `digest`, and object count.

```bash
python3 scripts/benchmark.py --urls http://127.0.0.1:8002 http://127.0.0.1:8003 --clients 6 --ops 50
```

---

## 5. Common Troubleshooting

- **`[Errno 98] Address already in use`:** Another process is bound to that `http_port` or `peer_port`. Stop the old process or adjust the port in `config/cluster.*.json`.
- **`[Errno 113] Connect call failed` (`EHOSTUNREACH`) on LAN:** A host firewall (`firewalld`) on the target machine is rejecting port `9000` or `8000`. Open the ports as shown above.
- **No leader elected:** Fewer than `quorum()` (`⌊N/2⌋ + 1`) nodes from `members` are reachable, or `data/<id>/` contains stale membership from an old config. Clear `data/<id>/` on a fresh start if the cluster config changed.
- **Corrupt `raft_meta.json`:** Delete that node's `data/<id>/` folder and restart; it will rejoin and replay the log from the leader.
