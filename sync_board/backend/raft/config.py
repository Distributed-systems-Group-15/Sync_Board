import os

# File paths
LOG_DIR = os.path.join(os.path.dirname(__file__), '') #Directory where logs are stored

TIMEOUT = 0 #How long node waits message from the leader
NEIGHBORS = {} # Lisr of all nodes in the network
