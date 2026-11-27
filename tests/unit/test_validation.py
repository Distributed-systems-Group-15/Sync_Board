import json
import unittest

from synboard.board.validation import MAX_BATCH_SIZE, MAX_POINTS_PER_STROKE, MAX_TEXT_LENGTH, validate_op


def stroke(**extra):
    obj = {"id": "s1", "type": "stroke", "points": [[1, 2], [3.5, 4]], "color": "#1f2937", "width": 3}
    obj.update(extra)
    return obj


def rect(**extra):
    obj = {"id": "r1", "type": "rect", "x": 10, "y": 20, "w": 40, "h": 30,
           "color": "#4f46e5", "width": 2, "fill": False}
    obj.update(extra)
    return obj


def add(obj):
    return {"kind": "add", "object": obj}


class ObjectsTheClientSends(unittest.TestCase):
    """One of each shape, with exactly the fields frontend/js produces."""

    def test_every_tool(self):
        shapes = [
            stroke(author="u1"),
            rect(author="u1"),
            rect(type="ellipse", fill=True),
            {"id": "l1", "type": "line", "x1": 0, "y1": 0, "x2": 5.5, "y2": 9, "color": "#000000", "width": 1},
            {"id": "a1", "type": "arrow", "x1": 0, "y1": 0, "x2": 5, "y2": 9, "color": "#000", "width": 20},
            {"id": "t1", "type": "text", "x": 3, "y": 4, "text": "hello", "color": "#16a34a",
             "size": 24, "bold": True},
        ]
        for obj in shapes:
            self.assertIsNone(validate_op(add(obj)), obj["type"])
            self.assertIsNone(validate_op({"kind": "update", "object": obj}), obj["type"])

    def test_other_kinds(self):
        self.assertIsNone(validate_op({"kind": "delete", "ids": ["a", "b"]}))
        self.assertIsNone(validate_op({"kind": "delete", "ids": []}))
        self.assertIsNone(validate_op({"kind": "clear"}))
        self.assertIsNone(validate_op({"kind": "batch", "ops": [add(rect()), {"kind": "delete", "ids": ["r1"]}]}))

    def test_single_point_stroke_is_a_dot(self):
        self.assertIsNone(validate_op(add(stroke(points=[[7, 7]]))))


class RejectedOperations(unittest.TestCase):
    def test_not_an_operation(self):
        for junk in (None, [], "add", 5):
            self.assertEqual(validate_op(junk), "operation must be an object")
        self.assertIn("unknown operation kind", validate_op({"kind": "explode"}))
        self.assertIn("unknown operation kind", validate_op({}))

    def test_object_needs_id_and_known_type(self):
        self.assertEqual(validate_op({"kind": "add"}), "object with string id required")
        self.assertEqual(validate_op(add(rect(id=7))), "object with string id required")
        self.assertEqual(validate_op(add(rect(id=""))), "object with string id required")
        self.assertEqual(validate_op(add(rect(id="x" * 65))), "object with string id required")
        self.assertIn("unknown object type", validate_op(add({"id": "x", "type": "blob"})))

    def test_coordinates_must_be_real_numbers(self):
        for bad in (None, "10", True, float("nan"), float("inf"), [1]):
            self.assertIn("needs a number", validate_op(add(rect(x=bad))), repr(bad))
        missing = rect()
        del missing["h"]
        self.assertIn("'h'", validate_op(add(missing)))

    def test_nan_from_the_wire(self):
        # python's json module accepts NaN, a browser's JSON.parse does not
        op = json.loads('{"kind": "add", "object": {"id": "r", "type": "rect", "x": NaN, "y": 0, "w": 1, "h": 1}}')
        self.assertIn("needs a number", validate_op(op))

    def test_stroke_points(self):
        # an empty or malformed point list makes the canvas renderer throw
        for bad in ([], [[1]], [[1, 2, 3]], [None], ["ab"], [[1, "2"]], "nope", None):
            self.assertIsNotNone(validate_op(add(stroke(points=bad))), repr(bad))
        too_many = [[0, 0]] * (MAX_POINTS_PER_STROKE + 1)
        self.assertIn("at most", validate_op(add(stroke(points=too_many))))
        self.assertIsNone(validate_op(add(stroke(points=[[0, 0]] * MAX_POINTS_PER_STROKE))))

    def test_text(self):
        base = {"id": "t", "type": "text", "x": 0, "y": 0, "size": 14}
        self.assertIn("text string", validate_op(add(base)))
        self.assertIn("text string", validate_op(add(dict(base, text=5))))
        self.assertEqual(validate_op(add(dict(base, text="x" * (MAX_TEXT_LENGTH + 1)))), "text too long")
        self.assertIsNone(validate_op(add(dict(base, text="x" * MAX_TEXT_LENGTH))))

    def test_style_fields(self):
        self.assertIn("color", validate_op(add(rect(color="red; background: url(x)"))))
        self.assertIn("color", validate_op(add(rect(color=None))))
        self.assertIn("width", validate_op(add(rect(width=0))))
        self.assertIn("width", validate_op(add(rect(width="3"))))
        self.assertIn("width", validate_op(add(rect(width=10_000))))
        self.assertIn("fill", validate_op(add(rect(fill="yes"))))

    def test_delete(self):
        for bad in ("abc", None, [1], ["ok", None], [""]):
            self.assertEqual(validate_op({"kind": "delete", "ids": bad}), "delete needs a list of ids")

    def test_batch(self):
        self.assertEqual(validate_op({"kind": "batch", "ops": "x"}), "batch needs a list of operations")
        self.assertEqual(validate_op({"kind": "batch", "ops": [{"kind": "clear"}] * (MAX_BATCH_SIZE + 1)}),
                         "batch needs a list of operations")
        nested = {"kind": "batch", "ops": [{"kind": "batch", "ops": []}]}
        self.assertEqual(validate_op(nested), "nested batches are not allowed")
        # the first bad sub-operation decides the message
        self.assertIn("unknown object type",
                      validate_op({"kind": "batch", "ops": [add(rect()), add({"id": "x", "type": "blob"})]}))


if __name__ == "__main__":
    unittest.main()
