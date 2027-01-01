"""Exec probes: no HTTP port on the host network."""

import time
from pathlib import Path

HEARTBEAT = Path("/tmp/dograh-sip-heartbeat")


def beat(ready):
    HEARTBEAT.write_text("ready" if ready else "draining")


def healthy(ready):
    try:
        return time.time() - HEARTBEAT.stat().st_mtime < 10 and (
            not ready or HEARTBEAT.read_text() == "ready"
        )
    except OSError:
        return False
