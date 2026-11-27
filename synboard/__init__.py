"""SynBoard - a distributed, real-time collaborative whiteboard.

Package layout (server side, Python standard library only):

    node.py           Entry point. Wires together all components of one server node.
    raft/             Raft consensus: leader election, log replication, membership changes,
                      and the term, vote and log on disk.
    board/            Whiteboard state machine fed by the committed Raft log, op validation.
    transport.py      Node-to-node message passing (JSON lines over TCP).
    api/              What browsers talk to: HTTP server and routes, WebSocket, sessions.
    logging_setup.py  Logging of all important events to console and data/<node>/node.log.
"""

__version__ = "1.0.0"
