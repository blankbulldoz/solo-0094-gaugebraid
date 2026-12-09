import os

SYNC_STRIDE = 512


def append_frame(path, content, mode):
    syncs = 0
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
                syncs += 1
        except OSError:
            out.truncate(before)
            raise
    return syncs


def retained_tail(path, limit):
    from collections import deque
    from json import loads

    with path.open("rb") as stream:
        return [loads(line) for line in deque(stream, maxlen=limit)]
