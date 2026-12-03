"""The JSON endpoints used by the dashboard, the scripts and the whiteboard page.

    GET  /api/status                     role, term, log, peers and metrics of this node
    GET  /api/cluster                    members and their URLs (browsers use it for failover)
    GET  /api/board?board=<id>           this node's copy of a board
    POST /api/cluster/remove?node=<id>   remove a node (has to go to the leader)
"""


def register_routes(server, status, membership):
    def remove_node(request):
        if request.method != "POST":
            return 405, {"error": "use POST"}
        ok, answer = membership.remove(request.param("node"))
        return (200 if ok else 409), answer

    server.route("/api/status", lambda request: (200, status.full()))
    server.route("/api/cluster", lambda request: (200, status.cluster()))
    server.route("/api/board", lambda request: (200, status.board_snapshot(request.param("board", "main"))))
    server.route("/api/cluster/remove", remove_node)
