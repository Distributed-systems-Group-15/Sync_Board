""" Simplest python raft algorithm I could find, might be a good starting point: 
https://www.c-sharpcorner.com/article/simulate-distributed-consensus-with-the-raft-protocol-simplified-using-python """
class RaftNode:
    def __init__(self):
        """Current state"""
        self.node_id = None
        self.leader_id = None
        self.role = None
    def become_leader(self):
        """What happens when node becomes leader"""
        self.role = "leader"
        self.leader_id = self.node_id
    def become_follower(self):
        """What happens when node becomes follower"""
        self.role = "follower"