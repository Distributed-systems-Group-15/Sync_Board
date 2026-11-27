#!/usr/bin/env python3
"""Measures commit latency and throughput, then checks that all replicas agree.

Simulated users (WebSocket clients) are spread over the given nodes. Each adds
rectangles to a fresh board and waits for the ack, which a node sends once the
operation is committed by a majority and applied locally.

    python3 scripts/benchmark.py --nodes 127.0.0.1:8001 127.0.0.1:8002 127.0.0.1:8003
    python3 scripts/benchmark.py --nodes <ip>:8000 <ip>:8000 <ip>:8000 --clients 6 --ops 100 --window 8

Exits with status 1 if operations were rejected or the replicas differ.
"""

import argparse
import asyncio
import json
import os
import statistics
import sys
import time
import urllib.request
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from synboard.api.websocket import connect  # noqa: E402


async def run_user(user_no, host, port, board, ops, window):
    """Returns (latencies in ms of the acknowledged operations, number of rejected ones)."""
    ws = await connect(host, port)
    await ws.send(json.dumps({"t": "hello", "board": board, "user": f"bench-{user_no}",
                              "name": f"bench-{user_no}", "color": "#888"}))
    while json.loads(await ws.recv()).get("t") != "welcome":
        pass

    latencies, sent_at = [], {}
    rejected = 0
    in_flight = asyncio.Semaphore(window)
    done = asyncio.Event()

    async def receiver():
        nonlocal rejected
        while len(latencies) + rejected < ops:
            msg = json.loads(await ws.recv())
            if msg.get("t") in ("ack", "nack") and msg.get("op_id") in sent_at:
                elapsed = (time.perf_counter() - sent_at.pop(msg["op_id"])) * 1000
                if msg["t"] == "ack":
                    latencies.append(elapsed)
                else:
                    rejected += 1
                in_flight.release()
        done.set()

    recv_task = asyncio.ensure_future(receiver())
    for i in range(ops):
        await in_flight.acquire()
        op_id = uuid.uuid4().hex
        obj = {"id": uuid.uuid4().hex[:16], "type": "rect", "x": (i * 13) % 900, "y": (user_no * 37) % 600,
               "w": 40, "h": 30, "color": "#4f46e5", "width": 2, "fill": False}
        sent_at[op_id] = time.perf_counter()
        await ws.send(json.dumps({"t": "op", "op": {"op_id": op_id, "kind": "add", "object": obj}}))
    await asyncio.wait_for(done.wait(), timeout=120)
    recv_task.cancel()
    await ws.close()
    return latencies, rejected


def http_json(url):
    with urllib.request.urlopen(url, timeout=3) as response:
        return json.loads(response.read())


def summarize(name, values):
    if not values:
        return f"{name:<22} no samples"
    values = sorted(values)
    p = lambda q: values[min(len(values) - 1, int(q * len(values)))]  # noqa: E731
    return (f"{name:<22} n={len(values):<5} mean={statistics.mean(values):7.1f} ms  "
            f"p50={p(0.5):7.1f}  p95={p(0.95):7.1f}  max={values[-1]:7.1f}")


async def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--nodes", nargs="+", required=True, help="host:http_port of nodes")
    parser.add_argument("--clients", type=int, default=3, help="simulated users (spread over nodes)")
    parser.add_argument("--ops", type=int, default=50, help="operations per user")
    parser.add_argument("--window", type=int, default=1,
                        help="ops a user may have in flight (1 = wait for each ack)")
    args = parser.parse_args()

    board = f"bench-{int(time.time())}-{uuid.uuid4().hex[:6]}"
    targets = []
    for i in range(args.clients):
        host, _, port = args.nodes[i % len(args.nodes)].rpartition(":")
        targets.append((i, host, int(port)))

    print(f"Benchmark: {args.clients} users x {args.ops} ops on board '{board}', "
          f"window={args.window}, nodes={args.nodes}")
    started = time.perf_counter()
    results = await asyncio.gather(*(run_user(i, h, p, board, args.ops, args.window)
                                     for i, h, p in targets))
    elapsed = time.perf_counter() - started
    rejected = sum(count for _, count in results)
    results = [latencies for latencies, _ in results]

    print("\nCommit latency (submit -> ack after majority commit):")
    for node in args.nodes:
        per_node = [lat for (i, h, p), lats in zip(targets, results)
                    if f"{h}:{p}" == node for lat in lats]
        print("  " + summarize(f"via {node}", per_node))
    all_latencies = [lat for lats in results for lat in lats]
    print("  " + summarize("all", all_latencies))
    if rejected:
        print(f"  {rejected} operations were rejected (nack)")
    print(f"\nThroughput: {len(all_latencies)} ops in {elapsed:.2f} s = "
          f"{len(all_latencies) / elapsed:.1f} committed ops/s")

    print("\nConsistency check (waiting for all replicas to converge)...")
    deadline = time.time() + 15
    while True:
        statuses = {}
        for node in args.nodes:
            try:
                status = http_json(f"http://{node}/api/status")
                statuses[status["node"]] = (status["last_applied"], status["digest"],
                                            status["boards"].get(board, 0))
            except OSError as exc:
                statuses[node] = ("unreachable", str(exc), 0)
        if len(set(statuses.values())) == 1 or time.time() > deadline:
            break
        time.sleep(0.5)
    for node, (applied, digest, count) in statuses.items():
        print(f"  {node:<6} last_applied={applied}  digest={digest}  objects on bench board={count}")
    expected = args.clients * args.ops
    same = len(set(statuses.values())) == 1
    complete = all(count == expected for _, _, count in statuses.values())
    print(f"  => replicas identical: {'YES' if same else 'NO'}; "
          f"all {expected} objects present everywhere: {'YES' if complete else 'NO'}")
    return same and complete and not rejected


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(main()) else 1)
