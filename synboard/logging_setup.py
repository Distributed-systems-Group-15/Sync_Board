"""Logging configuration.

The course requires every node to log all important events. Every node writes the
same log lines both to stdout and to ``<data_dir>/node.log`` so that the log can be
inspected after a demo (``scripts/cluster.sh logs``).
"""

from __future__ import annotations

import logging
import os
import sys


def setup_logging(node_id: str, data_dir: str, level: str = "INFO") -> logging.Logger:
    """Configure the ``synboard`` logger hierarchy and return the root project logger."""
    os.makedirs(data_dir, exist_ok=True)
    fmt = logging.Formatter(
        fmt=f"%(asctime)s.%(msecs)03d [{node_id}] %(levelname)-5s %(name)-18s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    logger = logging.getLogger("synboard")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.handlers.clear()

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    logger.addHandler(console)

    log_file = logging.FileHandler(os.path.join(data_dir, "node.log"), encoding="utf-8")
    log_file.setFormatter(fmt)
    logger.addHandler(log_file)

    logger.propagate = False
    return logger
