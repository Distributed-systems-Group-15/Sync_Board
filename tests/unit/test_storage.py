import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

from synboard.raft import CorruptState, RaftStorage
from synboard.raft.log import RaftLog


def entry(term, op_id="x", kind="command"):
    return {"term": term, "type": kind, "data": {"op_id": op_id}}


class StorageTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="synboard-test-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.opened = []

    def tearDown(self):
        for storage in self.opened:
            storage.close()

    def open(self, **options):
        storage = RaftStorage(self.dir, **options)
        self.opened.append(storage)
        return storage, storage.load()

    def log_file(self):
        with open(os.path.join(self.dir, "raft_log.jsonl"), "rb") as fh:
            return fh.read()


class SavingAndLoading(StorageTest):
    def test_new_node_starts_empty(self):
        _, state = self.open()
        self.assertEqual(state, (0, None, []))

    def test_data_dir_is_created(self):
        self.dir = os.path.join(self.dir, "a", "b")
        _, state = self.open()
        self.assertEqual(state, (0, None, []))

    def test_term_vote_and_log_survive_a_restart(self):
        for fsync in (False, True):
            with self.subTest(fsync=fsync):
                shutil.rmtree(self.dir)
                storage, _ = self.open(fsync=fsync)
                storage.save_meta(7, "n2")
                storage.append([entry(1, "a"), entry(1, "b")])
                storage.append([entry(7, "c")])
                storage.close()
                _, state = self.open()
                self.assertEqual(state, (7, "n2", [entry(1, "a"), entry(1, "b"), entry(7, "c")]))

    def test_meta_is_replaced_in_one_step(self):
        storage, _ = self.open()
        storage.save_meta(1, "n1")
        storage.save_meta(2, None)
        self.assertEqual(sorted(os.listdir(self.dir)), ["raft_log.jsonl", "raft_meta.json"])
        with open(storage.meta_path) as fh:
            self.assertEqual(json.load(fh), {"current_term": 2, "voted_for": None})

    def test_reads_files_written_by_the_first_version(self):
        with open(os.path.join(self.dir, "raft_meta.json"), "w") as fh:
            fh.write('{"current_term": 342, "voted_for": "lap1"}')
        with open(os.path.join(self.dir, "raft_log.jsonl"), "w") as fh:
            fh.write('{"term":24,"type":"noop","data":null}\n'
                     '{"term":24,"type":"command","data":{"op_id":"a","kind":"clear","board":"main"}}\n'
                     '{"term":30,"type":"config","data":{"members":{"lap1":{"host":"h","peer_port":1,"http_port":2}}}}\n')
        _, (term, voted_for, entries) = self.open()
        self.assertEqual((term, voted_for, len(entries)), (342, "lap1", 3))
        self.assertEqual(entries[2]["data"]["members"]["lap1"]["host"], "h")

    def test_damaged_meta_file_stops_the_node(self):
        for content in ("", "{not json", "[1, 2]", '{"current_term": "abc"}'):
            with open(os.path.join(self.dir, "raft_meta.json"), "w") as fh:
                fh.write(content)
            with self.assertRaises(CorruptState, msg=repr(content)) as caught:
                RaftStorage(self.dir).load()
            self.assertIn(self.dir, str(caught.exception))


class Truncating(StorageTest):
    def test_truncate_then_append(self):
        storage, _ = self.open()
        storage.append([entry(1, "a"), entry(1, "b"), entry(1, "c"), entry(1, "d")])
        storage.truncate(2)
        storage.append([entry(2, "e")])
        storage.close()
        _, (_, _, entries) = self.open()
        self.assertEqual(entries, [entry(1, "a"), entry(1, "b"), entry(2, "e")])

    def test_truncate_everything_and_nothing(self):
        storage, _ = self.open()
        storage.append([entry(1, "a"), entry(1, "b")])
        storage.truncate(5)
        self.assertEqual(len(self.log_file().splitlines()), 2)
        storage.truncate(0)
        self.assertEqual(self.log_file(), b"")
        storage.append([entry(3, "z")])
        self.assertEqual(self.log_file().count(b"\n"), 1)

    def test_entry_sizes_add_up_to_the_file(self):
        storage, _ = self.open()
        storage.append([entry(1, "a"), entry(1, "bb" * 50)])
        storage.append([entry(2, "c")])
        sizes = [storage.entry_size(i) for i in range(3)]
        self.assertEqual(sum(sizes), len(self.log_file()))
        self.assertGreater(sizes[1], sizes[0])
        storage.close()
        reopened, _ = self.open()
        self.assertEqual([reopened.entry_size(i) for i in range(3)], sizes)


class CrashesAndFullDisks(StorageTest):
    def test_half_written_last_entry_is_cut_off(self):
        storage, _ = self.open()
        storage.append([entry(1, "a"), entry(1, "b")])
        storage.close()
        with open(storage.log_path, "ab") as fh:
            fh.write(b'{"term":1,"type":"comm')

        storage, (_, _, entries) = self.open()
        self.assertEqual(entries, [entry(1, "a"), entry(1, "b")])
        # this used to glue the next entry onto the broken line and lose it on the restart after
        storage.append([entry(2, "c")])
        storage.close()
        _, (_, _, entries) = self.open()
        self.assertEqual(entries, [entry(1, "a"), entry(1, "b"), entry(2, "c")])

    def test_complete_entry_without_newline_counts_as_unfinished(self):
        with open(os.path.join(self.dir, "raft_log.jsonl"), "wb") as fh:
            fh.write(json.dumps(entry(1, "a")).encode() + b"\n" + json.dumps(entry(1, "b")).encode())
        storage, (_, _, entries) = self.open()
        self.assertEqual(entries, [entry(1, "a")])
        storage.append([entry(1, "c")])
        self.assertEqual(self.log_file().count(b"\n"), 2)

    def test_everything_after_a_damaged_line_is_dropped(self):
        good = json.dumps(entry(1, "a")).encode() + b"\n"
        with open(os.path.join(self.dir, "raft_log.jsonl"), "wb") as fh:
            fh.write(good + b"\x00\x00garbage\n" + good + b"42\n")
        _, (_, _, entries) = self.open()
        self.assertEqual(entries, [entry(1, "a")])
        self.assertEqual(self.log_file(), good)

    def test_failed_append_leaves_no_partial_line(self):
        storage, _ = self.open()
        storage.append([entry(1, "a")])
        real_write = os.write

        def disk_full(fd, data):
            real_write(fd, bytes(data)[:10])       # part of the line makes it to disk
            raise OSError(28, "No space left on device")

        with mock.patch("os.write", disk_full):
            with self.assertRaises(OSError):
                storage.append([entry(1, "b")])
        self.assertTrue(self.log_file().endswith(b'{"term":1,'), "the partial line is there for now")

        storage.append([entry(1, "c")])
        storage.close()
        _, (_, _, entries) = self.open()
        self.assertEqual(entries, [entry(1, "a"), entry(1, "c")])

    def test_failed_meta_write_keeps_the_old_value(self):
        storage, _ = self.open()
        storage.save_meta(3, "n1")
        with mock.patch("json.dump", side_effect=OSError(28, "No space left on device")):
            with self.assertRaises(OSError):
                storage.save_meta(4, "n2")
        storage.close()
        _, (term, voted_for, _) = self.open()
        self.assertEqual((term, voted_for), (3, "n1"))


class LogOnTopOfStorage(StorageTest):
    def make_log(self):
        storage = RaftStorage(self.dir)
        self.opened.append(storage)
        log = RaftLog(storage)
        log.load()
        return log

    def test_indexes_start_at_one(self):
        log = self.make_log()
        self.assertEqual((log.last_index, log.last_term, log.term_at(0), log.term_at(1)), (0, 0, 0, 0))
        log.append([entry(1, "a"), entry(2, "b")])
        self.assertEqual((log.last_index, log.last_term), (2, 2))
        self.assertEqual(log.entry(1), entry(1, "a"))
        self.assertEqual([log.term_at(i) for i in (0, 1, 2, 3)], [0, 1, 2, 0])

    def test_truncate_from(self):
        log = self.make_log()
        log.append([entry(1, "a"), entry(1, "b"), entry(1, "c")])
        log.truncate_from(2)
        self.assertEqual(log.last_index, 1)
        log.append([entry(2, "d")])
        reloaded = self.make_log()
        self.assertEqual([reloaded.entry(i)["data"]["op_id"] for i in (1, 2)], ["a", "d"])

    def test_batches(self):
        log = self.make_log()
        log.append([entry(1, f"op{i}") for i in range(10)])
        self.assertEqual(len(log.batch_from(1, 4, 10**9)), 4)
        self.assertEqual(len(log.batch_from(8, 4, 10**9)), 3)
        self.assertEqual(log.batch_from(11, 4, 10**9), [])
        one = len(json.dumps(entry(1, "op0"), separators=(",", ":"))) + 1
        self.assertEqual(len(log.batch_from(1, 64, one * 3)), 3)
        self.assertEqual(len(log.batch_from(1, 64, 1)), 1, "an entry larger than the limit still goes out alone")

    def test_latest_config(self):
        log = self.make_log()
        self.assertEqual(log.latest_config(), (0, None))
        log.append([entry(1, "a"),
                    {"term": 1, "type": "config", "data": {"members": {"n1": {}}}},
                    entry(1, "b"),
                    {"term": 2, "type": "config", "data": {"members": {"n1": {}, "n2": {}}}}])
        self.assertEqual(log.latest_config(), (4, {"n1": {}, "n2": {}}))
        log.truncate_from(4)
        self.assertEqual(log.latest_config(), (2, {"n1": {}}))

    def test_nothing_stays_in_memory_when_the_disk_refuses(self):
        log = self.make_log()
        log.append([entry(1, "a")])
        with mock.patch("os.write", side_effect=OSError(28, "No space left on device")):
            with self.assertRaises(OSError):
                log.append([entry(1, "b")])
        self.assertEqual(log.last_index, 1)


if __name__ == "__main__":
    unittest.main()
