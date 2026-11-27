import copy
import unittest

from synboard.board import BoardStateMachine


def add(op_id, object_id, board="main", **fields):
    obj = {"id": object_id, "type": "rect", "x": 0, "y": 0, "w": 10, "h": 10}
    obj.update(fields)
    return {"op_id": op_id, "kind": "add", "board": board, "user": "u1", "object": obj}


def ids(state, board="main"):
    return [obj["id"] for obj in state.snapshot(board)]


class ApplyingOperations(unittest.TestCase):
    def setUp(self):
        self.state = BoardStateMachine()

    def test_add_update_delete(self):
        self.state.apply(1, add("op1", "a"))
        self.state.apply(2, add("op2", "b"))
        self.assertEqual(ids(self.state), ["a", "b"])

        moved = add("op3", "a", x=50)
        moved["kind"] = "update"
        self.state.apply(3, moved)
        self.assertEqual(self.state.snapshot("main")[0]["x"], 50)
        self.assertEqual(ids(self.state), ["a", "b"], "an update keeps the z-order")

        self.state.apply(4, {"op_id": "op4", "kind": "delete", "board": "main", "ids": ["a", "nope"]})
        self.assertEqual(ids(self.state), ["b"])

    def test_update_does_not_bring_back_a_deleted_object(self):
        self.state.apply(1, add("op1", "a"))
        self.state.apply(2, {"op_id": "op2", "kind": "delete", "board": "main", "ids": ["a"]})
        late = add("op3", "a", x=99)
        late["kind"] = "update"
        self.assertTrue(self.state.apply(3, late), "it is still a new operation")
        self.assertEqual(ids(self.state), [])

    def test_re_adding_puts_the_object_on_top(self):
        for i, name in enumerate("abc", start=1):
            self.state.apply(i, add(f"op{i}", name))
        self.state.apply(4, {"op_id": "op4", "kind": "delete", "board": "main", "ids": ["a"]})
        self.state.apply(5, add("op5", "a"))
        self.assertEqual(ids(self.state), ["b", "c", "a"])

    def test_clear_and_batch(self):
        self.state.apply(1, add("op1", "a"))
        self.state.apply(2, {"op_id": "op2", "kind": "batch", "board": "main", "ops": [
            {"kind": "add", "object": {"id": "b", "type": "rect"}},
            {"kind": "add", "object": {"id": "c", "type": "rect"}},
            {"kind": "delete", "ids": ["a"]},
        ]})
        self.assertEqual(ids(self.state), ["b", "c"])
        self.state.apply(3, {"op_id": "op3", "kind": "clear", "board": "main"})
        self.assertEqual(ids(self.state), [])
        self.assertEqual(self.state.applied_ops, 3)

    def test_boards_are_separate(self):
        self.state.apply(1, add("op1", "a", board="main"))
        self.state.apply(2, add("op2", "b", board="other"))
        self.state.apply(3, {"op_id": "op3", "kind": "clear", "board": "other"})
        self.assertEqual(ids(self.state, "main"), ["a"])
        self.assertEqual(self.state.summary(), {"main": 1, "other": 0})
        self.assertEqual(self.state.snapshot("never-used"), [])


class ExactlyOnce(unittest.TestCase):
    def test_same_op_id_is_applied_once(self):
        state = BoardStateMachine()
        self.assertFalse(state.has_applied("op1"))
        self.assertTrue(state.apply(1, add("op1", "a")))
        digest = state.digest
        self.assertTrue(state.has_applied("op1"))

        # the same operation committed a second time, e.g. after a client retry
        self.assertFalse(state.apply(2, add("op1", "a", x=123)))
        self.assertEqual(state.snapshot("main")[0]["x"], 0)
        self.assertEqual(state.digest, digest)
        self.assertEqual(state.applied_ops, 1)


class Determinism(unittest.TestCase):
    def history(self):
        update = add("op3", "a", x=7)
        update["kind"] = "update"
        return [add("op1", "a"), add("op2", "b"), update,
                {"op_id": "op4", "kind": "delete", "board": "main", "ids": ["b"]}]

    def replay(self, commands):
        state = BoardStateMachine()
        for index, command in enumerate(commands, start=1):
            state.apply(index, copy.deepcopy(command))
        return state

    def test_same_log_same_digest(self):
        one, two = self.replay(self.history()), self.replay(self.history())
        self.assertEqual(one.digest, two.digest)
        self.assertEqual(one.boards, two.boards)
        self.assertNotEqual(one.digest, "0" * 64)

    def test_digest_depends_on_order_and_position(self):
        history = self.history()
        swapped = [history[1], history[0]] + history[2:]
        self.assertNotEqual(self.replay(history).digest, self.replay(swapped).digest)

        shifted = BoardStateMachine()
        shifted.apply(5, history[0])
        first = BoardStateMachine()
        first.apply(1, history[0])
        self.assertNotEqual(first.digest, shifted.digest)

    def test_malformed_entries_from_an_old_log_do_not_raise(self):
        state = BoardStateMachine()
        junk = [{"op_id": "j1", "kind": "add"},
                {"op_id": "j2", "kind": "add", "object": {"type": "rect"}},
                {"op_id": "j3", "kind": "delete", "ids": "abc"},
                {"op_id": "j4", "kind": "batch", "ops": [None, 5, {"kind": "clear"}]},
                {"op_id": "j5", "kind": "who-knows"},
                {"kind": "clear"}]
        for index, command in enumerate(junk, start=1):
            state.apply(index, command)
        self.assertEqual(ids(state), [])
        self.assertEqual(state.applied_ops, len(junk))


if __name__ == "__main__":
    unittest.main()
