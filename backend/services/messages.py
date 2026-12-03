"""Messages nodes send each other outside of Raft."""

CLIENT_REQUEST = "ClientRequest"    # any node -> leader: please append this operation
JOIN_REQUEST = "JoinRequest"        # new node -> any member, passed on to the leader
PRESENCE = "Presence"               # node -> all, once a second: my users and my role
CURSOR = "Cursor"                   # node -> all: one of my users moved the mouse

MAX_HOPS = 2    # how often a request is passed on while looking for the leader
