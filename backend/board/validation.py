"""Checks on board operations before they are allowed into the Raft log.

Whatever gets committed is replayed by every node and drawn by every browser,
so anything that could break a renderer has to be rejected here.
"""

import math
import re

OBJECT_TYPES = {"stroke", "rect", "ellipse", "line", "arrow", "text"}
OP_KINDS = {"add", "update", "delete", "clear", "batch"}

MAX_POINTS_PER_STROKE = 5000
MAX_TEXT_LENGTH = 2000
MAX_BATCH_SIZE = 1000
MAX_DELETE_IDS = 5000
MAX_ID_LENGTH = 64
MAX_STROKE_WIDTH = 200
MAX_FONT_SIZE = 500

HEX_COLOR = re.compile(r"#[0-9a-fA-F]{3,8}$")

# coordinates every object of a type must have
GEOMETRY = {
    "stroke": (),
    "rect": ("x", "y", "w", "h"),
    "ellipse": ("x", "y", "w", "h"),
    "line": ("x1", "y1", "x2", "y2"),
    "arrow": ("x1", "y1", "x2", "y2"),
    "text": ("x", "y"),
}


def is_number(value):
    # bool is an int subclass, and json.loads lets NaN/Infinity through
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def is_id(value):
    return isinstance(value, str) and 0 < len(value) <= MAX_ID_LENGTH


def is_color(value):
    return isinstance(value, str) and HEX_COLOR.match(value) is not None


def validate_op(op, nested=False):
    """Returns an error message for a bad operation, or None if it is fine.

    Checked before the operation enters the log: a committed operation is
    replayed by every node and cannot be removed afterwards.
    """
    if not isinstance(op, dict):
        return "operation must be an object"
    kind = op.get("kind")
    if kind not in OP_KINDS:
        return f"unknown operation kind {kind!r}"

    if kind in ("add", "update"):
        return _check_object(op.get("object"))

    if kind == "delete":
        ids = op.get("ids")
        if not isinstance(ids, list) or len(ids) > MAX_DELETE_IDS or not all(is_id(i) for i in ids):
            return "delete needs a list of ids"

    if kind == "batch":
        if nested:
            return "nested batches are not allowed"
        ops = op.get("ops")
        if not isinstance(ops, list) or len(ops) > MAX_BATCH_SIZE:
            return "batch needs a list of operations"
        for sub in ops:
            error = validate_op(sub, nested=True)
            if error:
                return error
    return None


def _check_object(obj):
    if not isinstance(obj, dict) or not is_id(obj.get("id")):
        return "object with string id required"
    kind = obj.get("type")
    if kind not in OBJECT_TYPES:
        return f"unknown object type {kind!r}"

    for field in GEOMETRY[kind]:
        if not is_number(obj.get(field)):
            return f"{kind} needs a number for {field!r}"

    if kind == "stroke":
        points = obj.get("points")
        if not isinstance(points, list) or len(points) > MAX_POINTS_PER_STROKE:
            return "stroke needs a list of at most %d points" % MAX_POINTS_PER_STROKE
        if not points or not all(_is_point(p) for p in points):
            return "stroke points must be [x, y] pairs"

    if kind == "text":
        text = obj.get("text")
        if not isinstance(text, str):
            return "text object needs a text string"
        if len(text) > MAX_TEXT_LENGTH:
            return "text too long"

    if "color" in obj and not is_color(obj["color"]):
        return "color must be a hex value like #1f2937"
    for field, limit in (("width", MAX_STROKE_WIDTH), ("size", MAX_FONT_SIZE)):
        if field in obj and not (is_number(obj[field]) and 0 < obj[field] <= limit):
            return f"{field} must be a number between 0 and {limit}"
    for field in ("fill", "bold"):
        if field in obj and not isinstance(obj[field], bool):
            return f"{field} must be true or false"
    return None


def _is_point(point):
    return isinstance(point, list) and len(point) == 2 and is_number(point[0]) and is_number(point[1])
