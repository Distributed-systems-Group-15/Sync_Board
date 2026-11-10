"""Persistent Raft state.

Raft requires ``currentTerm``, ``votedFor`` and the log to survive crashes, otherwise
a restarted node could vote twice in the same term or forget committed entries.

Files in the node's data directory:
    raft_meta.json   {"current_term": int, "voted_for": str | null}  (atomic replace)
    raft_log.jsonl   one log entry per line, append-only (rewritten on truncation)
"""

from __future__ import annotations

import json
import os
from typing import List, Optional, Tuple


class RaftStorage:
    def __init__(self, data_dir: str, fsync: bool = False) -> None:
        os.makedirs(data_dir, exist_ok=True)
        self.meta_path = os.path.join(data_dir, "raft_meta.json")
        self.log_path = os.path.join(data_dir, "raft_log.jsonl")
        self.fsync = fsync
        self._log_file = None

    def load(self) -> Tuple[int, Optional[str], List[dict]]:
        """Return (current_term, voted_for, log) from disk (empty state if new node)."""
        term, voted_for = 0, None
        if os.path.exists(self.meta_path):
            with open(self.meta_path, encoding="utf-8") as fh:
                meta = json.load(fh)
            term, voted_for = int(meta.get("current_term", 0)), meta.get("voted_for")

        log: List[dict] = []
        if os.path.exists(self.log_path):
            with open(self.log_path, encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        log.append(json.loads(line))
                    except ValueError:
                        break  # torn write at the end of the file after a crash
        self._log_file = open(self.log_path, "a", encoding="utf-8")
        return term, voted_for, log

    def save_meta(self, current_term: int, voted_for: Optional[str]) -> None:
        tmp_path = self.meta_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump({"current_term": current_term, "voted_for": voted_for}, fh)
            fh.flush()
            if self.fsync:
                os.fsync(fh.fileno())
        os.replace(tmp_path, self.meta_path)

    def append(self, entries: List[dict]) -> None:
        for entry in entries:
            self._log_file.write(json.dumps(entry, separators=(",", ":")) + "\n")
        self._log_file.flush()
        if self.fsync:
            os.fsync(self._log_file.fileno())

    def rewrite(self, log: List[dict]) -> None:
        """Replace the whole log file (used after a conflicting suffix is truncated)."""
        self._log_file.close()
        tmp_path = self.log_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            for entry in log:
                fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
        os.replace(tmp_path, self.log_path)
        self._log_file = open(self.log_path, "a", encoding="utf-8")
