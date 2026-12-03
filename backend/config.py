"""Command line, cluster file and timing settings of a node."""

import argparse
import json
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass
class Timing:
    """Intervals in seconds. The defaults are for real networks, tests use shorter ones."""
    heartbeat: float = 0.25
    election_timeout: tuple = (1.5, 3.0)
    presence_interval: float = 1.0
    presence_ttl: float = 3.5           # a peer silent for this long is shown as down
    op_retry: float = 1.0               # send an uncommitted operation to the leader again
    op_timeout: float = 30.0            # then give up and tell the browser
    join_retry: float = 2.0
    keepalive_interval: float = 10.0    # ping browsers this often
    keepalive_timeout: float = 30.0     # and drop the ones that stay silent this long


@dataclass
class NodeConfig:
    node_id: str
    info: dict                  # how others reach this node: {"host", "peer_port", "http_port"}
    bootstrap_members: dict     # the initial cluster; empty for a node that joins a running one
    data_dir: str
    known_nodes: dict = field(default_factory=dict)     # everything listed in the cluster file
    bind_host: str = "0.0.0.0"
    join: list = field(default_factory=list)            # (host, peer_port) of existing members
    fsync: bool = False
    frontend_dir: Path = PROJECT_ROOT / "frontend"
    timing: Timing = field(default_factory=Timing)


def node_url(info):
    return f"http://{info['host']}:{info['http_port']}"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(prog="python3 -m synboard.node",
                                     description="Run one SynBoard server node.")
    parser.add_argument("--id", required=True, help="unique node id, e.g. n1")
    parser.add_argument("--config", help="cluster JSON with the initial members")
    parser.add_argument("--host", help="address other nodes and browsers use to reach this node")
    parser.add_argument("--peer-port", type=int, help="TCP port for node-to-node messages")
    parser.add_argument("--http-port", type=int, help="HTTP/WebSocket port for browsers")
    parser.add_argument("--bind", default="0.0.0.0", help="interface to listen on")
    parser.add_argument("--join", nargs="+", default=[], metavar="HOST:PEER_PORT",
                        help="existing member(s) to ask for admission, for a node not in --config")
    parser.add_argument("--data-dir", help="where the Raft state and node.log are kept")
    parser.add_argument("--fsync", action="store_true",
                        help="sync every write to disk (survives a machine crash, slower)")
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def load_cluster_file(path):
    """Returns {node_id: {"host", "peer_port", "http_port"}} from a cluster JSON file."""
    try:
        with open(path, encoding="utf-8") as fh:
            nodes = json.load(fh)["nodes"]
        return {node_id: {"host": str(info["host"]), "peer_port": int(info["peer_port"]),
                          "http_port": int(info["http_port"])}
                for node_id, info in nodes.items()}
    except OSError as exc:
        raise SystemExit(f"cannot read cluster file {path}: {exc}")
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise SystemExit(f"{path} is not a valid cluster file ({exc!r}); expected "
                         '{"nodes": {"n1": {"host": ..., "peer_port": ..., "http_port": ...}}}')


def load_config(args):
    known_nodes = load_cluster_file(args.config) if args.config else {}

    if args.id in known_nodes:
        # one of the initial nodes: they all start from the same member list
        info = dict(known_nodes[args.id])
        bootstrap = known_nodes
    else:
        # a new node for a running cluster: it has no members until the leader adds it
        if not (args.host and args.peer_port and args.http_port and args.join):
            raise SystemExit("a node not listed in --config needs --host, --peer-port, "
                             "--http-port and --join")
        info, bootstrap = {}, {}
    if args.host:
        info["host"] = args.host
    if args.peer_port:
        info["peer_port"] = args.peer_port
    if args.http_port:
        info["http_port"] = args.http_port

    return NodeConfig(
        node_id=args.id, info=info, bootstrap_members=bootstrap, known_nodes=known_nodes,
        data_dir=args.data_dir or str(PROJECT_ROOT / "data" / args.id),
        bind_host=args.bind, join=[_address(text) for text in args.join], fsync=args.fsync)


def _address(text):
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        raise SystemExit(f"--join expects host:peer_port, got {text!r}")
    return host, int(port)
