"""The JSON endpoints used by the dashboard, the scripts and the whiteboard page.

    GET  /api/status                  role, term, log, peers and metrics of this node
    GET  /api/cluster                 members and their URLs (browsers use it for failover)
    GET  /api/board?board=<id>        this node's copy of a board
    POST /api/cluster/remove?node=<id>   remove a node (ask the leader)
"""


def register_routes(server, node):
    def remove_node(request):
        if request.method != "POST":
            return 405, {"error": "use POST"}
        ok, result = node.remove_member(request.param("node"))
        return (200 if ok else 409), result

    server.route("/api/status", lambda request: (200, node.status()))
    server.route("/api/cluster", lambda request: (200, node.cluster_info()))
    server.route("/api/board", lambda request: (200, node.board_snapshot(request.param("board", "main"))))
    server.route("/api/cluster/remove", remove_node)
