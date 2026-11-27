"""SynBoard - a distributed, real-time collaborative whiteboard.

Package layout (server side, Python standard library only):

    node.py           Entry point. Wires together all components of one server node.
    raft.py           Raft consensus: leader election, log replication, membership changes.
    board/            Whiteboard state machine fed by the committed Raft log, op validation.
    storage.py        Persistent Raft state (current term, vote, log) on local disk.
    transport.py      Node-to-node message passing (JSON lines over TCP).
    clients.py        Per-browser WebSocket session with its own outgoing queue.
    web.py            Minimal HTTP server: static files, JSON API and WebSocket upgrade.
    websocket.py      RFC 6455 WebSocket framing (server and client side).
    logging_setup.py  Logging of all important events to console and data/<node>/node.log.
"""

__version__ = "1.0.0"
