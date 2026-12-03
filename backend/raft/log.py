"""The replicated log. Indexes start at 1, as in the Raft paper."""

from .messages import ENTRY_CONFIG


class RaftLog:
    def __init__(self, storage):
        self._storage = storage
        self._entries = []

    def load(self):
        """Reads everything from disk. Returns (current_term, voted_for)."""
        term, voted_for, self._entries = self._storage.load()
        return term, voted_for

    @property
    def last_index(self):
        return len(self._entries)

    @property
    def last_term(self):
        return self.term_at(self.last_index)

    def term_at(self, index):
        if 0 < index <= len(self._entries):
            return self._entries[index - 1]["term"]
        return 0

    def entry(self, index):
        return self._entries[index - 1]

    def append(self, entries):
        # disk first, so memory never holds something the disk refused
        self._storage.append(entries)
        self._entries.extend(entries)

    def truncate_from(self, index):
        """Drops entry `index` and everything after it."""
        self._storage.truncate(index - 1)
        del self._entries[index - 1:]

    def batch_from(self, index, max_entries, max_bytes):
        """Entries from `index` on, limited by count and size. One always fits."""
        batch, size = [], 0
        for position in range(index - 1, min(len(self._entries), index - 1 + max_entries)):
            size += self._storage.entry_size(position)
            if batch and size > max_bytes:
                break
            batch.append(self._entries[position])
        return batch

    def latest_config(self):
        """(index, members) of the newest membership entry, or (0, None)."""
        for index in range(len(self._entries), 0, -1):
            entry = self._entries[index - 1]
            if entry["type"] == ENTRY_CONFIG:
                return index, entry["data"]["members"]
        return 0, None
