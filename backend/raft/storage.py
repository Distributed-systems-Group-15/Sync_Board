"""What Raft has to keep across restarts: the term, the vote and the log.

    raft_meta.json   {"current_term": 3, "voted_for": "n2"}
    raft_log.jsonl   one log entry per line
"""

import json
import logging
import os

logger = logging.getLogger("synboard.storage")


class CorruptState(Exception):
    """The files on disk cannot be trusted any more."""


class RaftStorage:
    def __init__(self, data_dir, fsync=False):
        os.makedirs(data_dir, exist_ok=True)
        self.data_dir = data_dir
        self.meta_path = os.path.join(data_dir, "raft_meta.json")
        self.log_path = os.path.join(data_dir, "raft_log.jsonl")
        # off by default: a killed process loses nothing either way, only a
        # machine crash can, and syncing every write is slow on the demo VMs
        self.fsync = fsync
        self._fd = None
        self._offsets = []      # where each entry starts in the log file
        self._size = 0          # end of the last complete entry
        self._torn = False      # a failed write may have left half a line behind

    def load(self):
        """Returns (current_term, voted_for, entries)."""
        term, voted_for = self._load_meta()
        entries = self._load_log()
        self._fd = os.open(self.log_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        return term, voted_for, entries

    def _load_meta(self):
        try:
            with open(self.meta_path, encoding="utf-8") as fh:
                meta = json.load(fh)
            return int(meta.get("current_term", 0)), meta.get("voted_for")
        except FileNotFoundError:
            return 0, None
        except (ValueError, TypeError, AttributeError) as exc:
            # Guessing here could let this node vote twice in one term.
            raise CorruptState(
                f"{self.meta_path} is damaged ({exc}). Delete the data directory "
                f"{self.data_dir} to bring this node back empty; it copies the log from the leader."
            ) from exc

    def _load_log(self):
        try:
            with open(self.log_path, "rb") as fh:
                data = fh.read()
        except FileNotFoundError:
            return []

        entries, pos = [], 0
        while True:
            end = data.find(b"\n", pos)
            if end < 0:
                break               # no newline: this write never finished
            line = data[pos:end]
            if line.strip():
                try:
                    entry = json.loads(line)
                    entry["term"], entry["type"]
                except (ValueError, TypeError, KeyError):
                    break
                entries.append(entry)
                self._offsets.append(pos)
            pos = end + 1
        self._size = pos

        if pos < len(data):
            # Cut the damaged part off. Left in place, the next entry would be
            # appended to the same line and be lost on the following restart.
            logger.warning("%s: dropping %d damaged bytes after entry %d",
                           self.log_path, len(data) - pos, len(entries))
            os.truncate(self.log_path, pos)
        return entries

    def save_meta(self, current_term, voted_for):
        tmp_path = self.meta_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump({"current_term": current_term, "voted_for": voted_for}, fh)
            fh.flush()
            if self.fsync:
                os.fsync(fh.fileno())
        os.replace(tmp_path, self.meta_path)
        if self.fsync:
            self._sync_directory()

    def append(self, entries):
        lines = [json.dumps(entry, separators=(",", ":")).encode() + b"\n" for entry in entries]
        self._drop_torn_tail()
        try:
            _write_all(self._fd, b"".join(lines))
            if self.fsync:
                os.fsync(self._fd)
        except OSError:
            self._torn = True
            raise
        for line in lines:
            self._offsets.append(self._size)
            self._size += len(line)

    def truncate(self, keep):
        """Keeps the first `keep` entries and drops the rest."""
        self._drop_torn_tail()
        if keep >= len(self._offsets):
            return
        os.ftruncate(self._fd, self._offsets[keep])
        if self.fsync:
            os.fsync(self._fd)
        self._size = self._offsets[keep]
        del self._offsets[keep:]

    def entry_size(self, position):
        """Bytes entry number `position` (0-based) takes on disk."""
        last = position + 1 == len(self._offsets)
        return (self._size if last else self._offsets[position + 1]) - self._offsets[position]

    def close(self):
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def _drop_torn_tail(self):
        if self._torn:
            os.ftruncate(self._fd, self._size)
            self._torn = False

    def _sync_directory(self):
        # makes the rename itself durable
        fd = os.open(self.data_dir, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]
