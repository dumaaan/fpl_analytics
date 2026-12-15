"""Logging for the command-line tools: one format, UTC times, a timer per step.

Libraries in this package only call `logging.getLogger(__name__)`; the entry
points call `setup_logging()` once. In GitHub Actions the output is the
run's log.
"""

import logging
import os
import sys
import time
from contextlib import contextmanager


class _UTCFormatter(logging.Formatter):
    converter = time.gmtime


def setup_logging(level: str | None = None) -> None:
    """Send this package's log records to stderr. FPL_LOG_LEVEL=DEBUG shows more."""
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_UTCFormatter("%(asctime)sZ %(levelname)-7s %(name)s: %(message)s",
                                       datefmt="%Y-%m-%dT%H:%M:%S"))
    root = logging.getLogger("fpl_analytics")
    root.handlers[:] = [handler]
    root.setLevel(level or os.environ.get("FPL_LOG_LEVEL", "INFO"))
    root.propagate = False


@contextmanager
def step(log: logging.Logger, name: str):
    """Log the start and the duration of one pipeline step."""
    log.info("%s...", name)
    started = time.monotonic()
    yield
    log.info("%s: done in %.1f s", name, time.monotonic() - started)
