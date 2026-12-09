import os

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


def retained_tail(path, limit):
    from collections import deque
    from json import loads

    with path.open("rb") as stream:
        return [loads(line) for line in deque(stream, maxlen=limit)]


def read_frames(path, wanted, budget):
    """Read selected NDJSON frames from one segment without exceeding a byte budget.

    ``wanted`` maps frame number to the sample indexes required inside that
    frame (an empty set means the whole frame). ``budget`` is the remaining
    number of bytes this query may pull from disk. Returns (frames, read_bytes,
    budget_exhausted). Every byte pulled from the segment counts, including
    lines and skipped samples, so callers cannot bypass the query-wide raw
    evidence limit by pointing at a large segment.
    """
    from json import loads

    remaining = dict(wanted)
    frames = {}
    read_bytes = 0
    exhausted = False
    with path.open("rb") as stream:
        for line in stream:
            read_bytes += len(line)
            if read_bytes > budget:
                exhausted = True
                break
            row = loads(line)
            mark = row.get("frame")
            if mark not in remaining:
                continue
            indexes = remaining.pop(mark)
            if indexes:
                row["samples"] = [sample for offset, sample in enumerate(row["samples"])
                                  if offset in indexes]
            frames[mark] = (row, len(line))
            if not remaining:
                break
    return frames, read_bytes, exhausted
