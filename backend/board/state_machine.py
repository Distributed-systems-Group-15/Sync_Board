"""The whiteboard itself: every node keeps a copy and changes it only by
applying committed log entries, in log order.

It is deterministic: it does not read the clock or use the network, so every
node that applies the same log gets the same board.

    boards[board_id][object_id] = object      (dict order is the z-order)
"""

import hashlib
import json
from collections import deque

# how many op ids we remember for duplicate detection
DEDUP_WINDOW = 200_000


class BoardStateMachine:
    def __init__(self):
        self.boards = {}
        self.applied_ops = 0
        # hash chain over every applied command; two nodes that applied the
        # same log prefix must end up with the same value
        self.digest = "0" * 64
        self._seen = set()
        self._seen_order = deque()

    def has_applied(self, op_id):
        return op_id in self._seen

    def apply(self, index, command):
        """Applies one committed command. False means it was a retransmission."""
        op_id = command.get("op_id")
        if op_id in self._seen:
            return False
        self._remember(op_id)

        board = self.boards.setdefault(command.get("board", "main"), {})
        self._apply_op(board, command)

        canonical = json.dumps(command, sort_keys=True, separators=(",", ":"))
        self.digest = hashlib.sha256(f"{self.digest}|{index}|{canonical}".encode()).hexdigest()
        self.applied_ops += 1
        return True

    def _apply_op(self, board, op):
        # Must never raise and must do the same thing on every node. Commands
        # are validated before they are proposed, the isinstance checks only
        # matter for logs written by older versions.
        kind = op.get("kind")
        if kind in ("add", "update"):
            obj = op.get("object")
            if not isinstance(obj, dict) or not isinstance(obj.get("id"), str):
                return
            # an update never brings back something another user deleted
            if kind == "add" or obj["id"] in board:
                board[obj["id"]] = obj
        elif kind == "delete":
            ids = op.get("ids")
            for object_id in ids if isinstance(ids, list) else ():
                if isinstance(object_id, str):
                    board.pop(object_id, None)
        elif kind == "clear":
            board.clear()
        elif kind == "batch":
            ops = op.get("ops")
            for sub in ops if isinstance(ops, list) else ():
                if isinstance(sub, dict):
                    self._apply_op(board, sub)

    def _remember(self, op_id):
        if op_id is None:
            return
        self._seen.add(op_id)
        self._seen_order.append(op_id)
        if len(self._seen_order) > DEDUP_WINDOW:
            self._seen.discard(self._seen_order.popleft())

    def snapshot(self, board_id):
        return list(self.boards.get(board_id, {}).values())

    def summary(self):
        return {board_id: len(objects) for board_id, objects in self.boards.items()}
