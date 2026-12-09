import os

# Forensic mode syncs in 2 KiB slices: a 512-sample frame (about 32 KiB) is
# flushed roughly every sixteenth slice, so a bulk frame still pays its way to
# the medium in stages while leaving room for another probe's accepted batch.
SYNC_STRIDE = 2048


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


def retained_tail(path, limit):
    from collections import deque
    from json import loads

    with path.open("rb") as stream:
        return [loads(line) for line in deque(stream, maxlen=limit)]
