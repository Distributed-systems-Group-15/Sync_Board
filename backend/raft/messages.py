"""Names used in Raft messages and log entries."""

FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"

REQUEST_VOTE = "RequestVote"
REQUEST_VOTE_REPLY = "RequestVoteReply"
APPEND_ENTRIES = "AppendEntries"            # also the heartbeat
APPEND_ENTRIES_REPLY = "AppendEntriesReply"
MESSAGE_TYPES = {REQUEST_VOTE, REQUEST_VOTE_REPLY, APPEND_ENTRIES, APPEND_ENTRIES_REPLY}

# a log entry is {"term": 3, "type": ..., "data": ...}
ENTRY_NOOP = "noop"         # written by every new leader
ENTRY_COMMAND = "command"   # one whiteboard operation
ENTRY_CONFIG = "config"     # membership: {"members": {id: {host, peer_port, http_port}}}
