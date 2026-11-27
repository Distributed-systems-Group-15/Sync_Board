import logging

# keep node logging out of the test output; set SYNBOARD_TEST_LOG=1 to see it
import os

if not os.environ.get("SYNBOARD_TEST_LOG"):
    _quiet = logging.getLogger("synboard")
    _quiet.addHandler(logging.NullHandler())
    _quiet.propagate = False
