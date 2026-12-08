from .faults import conflict, invalid
from .histogram import BUCKETS, Distribution
from .sample import MAX_TICK, integer

WIDTH = 64
AHEAD = 16
KEPT = 8


class Windows:
    def __init__(self):
        self.frontier = 0
        self.rows: dict[int, dict[str, Distribution]] = {}

    def preflight(self, samples):
        for row in samples:
            if row.tick < self.frontier:
                raise conflict("sealed_window", "批段包含封线之前的样本")
            if row.tick >= self.frontier + WIDTH * AHEAD:
                raise conflict("ahead_of_window", "样本超出当前开放区间")

    def merge(self, samples):
        for row in samples:
            bucket = row.tick // WIDTH * WIDTH
            operations = self.rows.setdefault(bucket, {})
            if row.operation not in operations:
                operations[row.operation] = Distribution()
            operations[row.operation].add(row.micros)

    def advance(self, value):
        tick = integer(value, "frontier", 0, MAX_TICK + 1)
        if tick % WIDTH:
            raise invalid("unaligned_frontier", "封线必须与拍窗边缘对齐")
        if tick < self.frontier:
            raise conflict("frontier_regression", "封线不能倒退")
        self.frontier = tick
        oldest = max(0, tick - WIDTH * KEPT)
        for start in tuple(self.rows):
            if start < oldest:
                del self.rows[start]
        return self.view()

    def view(self):
        return {"frontier": self.frontier, "width": WIDTH, "ahead_windows": AHEAD,
                "earliest_retained": max(0, self.frontier - WIDTH * KEPT),
                "upper_us": list(BUCKETS), "windows": [
                    {"start": start, "end": start + WIDTH, "sealed": start < self.frontier,
                     "operations": {name: dist.view() for name, dist in self.rows[start].items()}}
                    for start in sorted(self.rows)]}
