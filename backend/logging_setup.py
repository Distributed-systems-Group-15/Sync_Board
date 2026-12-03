"""Logging: every node writes the same lines to stdout and to <data_dir>/node.log."""

import logging
import logging.handlers
import os
import sys

MAX_LOG_BYTES = 20 * 1024 * 1024    # node.log is rotated at this size, two old files are kept


def setup_logging(node_id, data_dir, level="INFO"):
    os.makedirs(data_dir, exist_ok=True)
    formatter = logging.Formatter(
        fmt=f"%(asctime)s.%(msecs)03d [{node_id}] %(levelname)-5s %(name)-18s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S")

    logger = logging.getLogger("synboard")
    logger.setLevel(getattr(logging, str(level).upper(), logging.INFO))
    logger.handlers.clear()
    logger.propagate = False

    console = logging.StreamHandler(sys.stdout)
    log_file = logging.handlers.RotatingFileHandler(
        os.path.join(data_dir, "node.log"), maxBytes=MAX_LOG_BYTES, backupCount=2, encoding="utf-8")
    for handler in (console, log_file):
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    # with a full disk every log call would otherwise print its own traceback
    logging.raiseExceptions = False
    return logger
