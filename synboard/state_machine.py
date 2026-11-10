"""The replicated whiteboard state machine.

Every node holds an identical copy of all boards. The state only changes by applying
*committed* Raft log entries, in log order. ``apply()`` is deterministic, so the same
log prefix always produces the same state on every node (state machine replication).

State:
    boards[board_id] = {object_id: object}   (dict order = z-order, last drawn on top)

Operations (``kind``):
    add     {"object": {...}}           add (or replace) one object
    update  {"object": {...}}           replace an existing object (move / restyle / edit)
                                        - ignored if the object was deleted meanwhile
    delete  {"ids": [...]}              delete objects
    clear   {}                          delete everything on the board
    batch   {"ops": [op, ...]}          several operations applied atomically

Every operation carries a globally unique ``op_id``. Duplicates (e.g. a client
re-sending after failing over to another node) are ignored, which gives
exactly-once semantics on top of at-least-once delivery.

``digest`` is a hash chain over all applied operations. Two nodes with the same
``last_applied`` index must have the same digest - this is shown on the dashboard
as a visible consistency check.
"""

from __future__ import annotations

import hashlib
import json
from collections import deque
from typing import Dict, List, Optional

OBJECT_TYPES = {"stroke", "rect", "ellipse", "line", "arrow", "text"}
OP_KINDS = {"add", "update", "delete", "clear", "batch"}
MAX_POINTS_PER_STROKE = 5000
MAX_TEXT_LENGTH = 2000
MAX_BATCH_SIZE = 1000
DEDUP_WINDOW = 200_000


def validate_op(op: dict, depth: int = 0) -> Optional[str]:
    """Return an error message if the client operation is malformed, else None."""
    if not isinstance(op, dict):
        return "operation must be an object"
    kind = op.get("kind")
    if kind not in OP_KINDS:
        return f"unknown operation kind {kind!r}"
    if kind in ("add", "update"):
        obj = op.get("object")
        if not isinstance(obj, dict) or not isinstance(obj.get("id"), str):
            return "object with string id required"
        if obj.get("type") not in OBJECT_TYPES:
            return f"unknown object type {obj.get('type')!r}"
        if obj["type"] == "stroke":
            points = obj.get("points")
            if not isinstance(points, list) or len(points) > MAX_POINTS_PER_STROKE:
                return "stroke needs a list of at most %d points" % MAX_POINTS_PER_STROKE
        if obj["type"] == "text" and len(str(obj.get("text", ""))) > MAX_TEXT_LENGTH:
            return "text too long"
    elif kind == "delete":
        ids = op.get("ids")
        if not isinstance(ids, list) or not all(isinstance(i, str) for i in ids):
            return "delete needs a list of ids"
    elif kind == "batch":
        if depth > 0:
            return "nested batches are not allowed"
        ops = op.get("ops")
        if not isinstance(ops, list) or len(ops) > MAX_BATCH_SIZE:
            return "batch needs a list of operations"
        for sub in ops:
            error = validate_op(sub, depth + 1)
            if error:
                return error
    return None


class BoardStateMachine:
    def __init__(self) -> None:
        self.boards: Dict[str, Dict[str, dict]] = {}
        self._seen_op_ids: set = set()
        self._seen_order: deque = deque()
        self.digest = "0" * 64
        self.applied_ops = 0

    def has_applied(self, op_id: Optional[str]) -> bool:
        return op_id in self._seen_op_ids

    def apply(self, index: int, command: dict) -> bool:
        """Apply one committed command. Returns False if it was a duplicate."""
        op_id = command.get("op_id")
        if op_id in self._seen_op_ids:
            return False
        self._remember(op_id)
        board = self.boards.setdefault(command.get("board", "main"), {})
        self._apply_op(board, command)
        canonical = json.dumps(command, sort_keys=True, separators=(",", ":"))
        self.digest = hashlib.sha256(f"{self.digest}|{index}|{canonical}".encode()).hexdigest()
        self.applied_ops += 1
        return True

    def _apply_op(self, board: Dict[str, dict], op: dict) -> None:
        kind = op.get("kind")
        if kind == "add":
            obj = op["object"]
            board[obj["id"]] = obj
        elif kind == "update":
            obj = op["object"]
            if obj["id"] in board:  # do not resurrect concurrently deleted objects
                board[obj["id"]] = obj
        elif kind == "delete":
            for object_id in op["ids"]:
                board.pop(object_id, None)
        elif kind == "clear":
            board.clear()
        elif kind == "batch":
            for sub in op["ops"]:
                self._apply_op(board, sub)

    def _remember(self, op_id: Optional[str]) -> None:
        if op_id is None:
            return
        self._seen_op_ids.add(op_id)
        self._seen_order.append(op_id)
        if len(self._seen_order) > DEDUP_WINDOW:
            self._seen_op_ids.discard(self._seen_order.popleft())

    def snapshot(self, board_id: str) -> List[dict]:
        return list(self.boards.get(board_id, {}).values())

    def summary(self) -> Dict[str, int]:
        return {board_id: len(objects) for board_id, objects in self.boards.items()}
