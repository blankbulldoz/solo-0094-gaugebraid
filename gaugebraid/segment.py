import os
from time import monotonic_ns

SYNC_STRIDE = 512


def append_frame(path, content, mode):
    with path.open("ab", buffering=0) as out:
        before = out.tell()
        stride = SYNC_STRIDE if mode == "forensic" else len(content)
        try:
            for offset in range(0, len(content), stride):
                remainder = memoryview(content)[offset:offset + stride]
                while remainder:
                    written = out.write(remainder)
                    if not written:
                        raise OSError("empty evidence write")
                    remainder = remainder[written:]
                os.fsync(out.fileno())
        except OSError:
            out.truncate(before)
            raise


def append_observed(path, content, mode):
    """Candidate-profile write with the same frame semantics plus measured sync work."""
    started = monotonic_ns()
    with path.open("ab", buffering=0) as out:
        before = out.tell()
        stride = SYNC_STRIDE if mode == "forensic" else len(content)
        fsyncs = 0
        try:
            for offset in range(0, len(content), stride):
                remainder = memoryview(content)[offset:offset + stride]
                while remainder:
                    written = out.write(remainder)
                    if not written:
                        raise OSError("empty evidence write")
                    remainder = remainder[written:]
                os.fsync(out.fileno())
                fsyncs += 1
        except OSError:
            out.truncate(before)
            raise
    return {"bytes": len(content), "fsyncs": fsyncs, "elapsed_ns": monotonic_ns() - started}


def retained_tail(path, limit):
    from collections import deque
    from json import loads

    with path.open("rb") as stream:
        return [loads(line) for line in deque(stream, maxlen=limit)]
