import os
import time
import uuid
from pathlib import Path


class Process:
    def __init__(self):
        self.token = uuid.uuid4().hex
        self.started = time.monotonic_ns()

    def read(self):
        result = {"pid": os.getpid(), "instance": self.token,
                  "uptime_ms": (time.monotonic_ns() - self.started) // 1_000_000}
        try:
            fields = Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
            io_rows = Path("/proc/self/io").read_text().splitlines()
            result["linux"] = {"available": True, "start_ticks": int(fields[19]),
                               "cpu_ticks": int(fields[11]) + int(fields[12]), "threads": int(fields[17]),
                               "rss_bytes": int(fields[21]) * os.sysconf("SC_PAGE_SIZE"),
                               "io": {name: int(value) for name, value in (row.split(":", 1) for row in io_rows)}}
        except (OSError, ValueError, IndexError):
            result["linux"] = {"available": False}
        return result
