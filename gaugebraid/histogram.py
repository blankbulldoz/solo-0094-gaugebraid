from bisect import bisect_left
from dataclasses import dataclass, field

BUCKETS = (64, 128, 256, 512, 1024, 4096, 16384)


@dataclass(slots=True)
class Distribution:
    counts: list[int] = field(default_factory=lambda: [0] * (len(BUCKETS) + 1))
    count: int = 0
    total: int = 0
    minimum: int | None = None
    maximum: int | None = None

    def add(self, micros):
        self.counts[bisect_left(BUCKETS, micros)] += 1
        self.count += 1
        self.total += micros
        self.minimum = micros if self.minimum is None else min(self.minimum, micros)
        self.maximum = micros if self.maximum is None else max(self.maximum, micros)

    def view(self):
        return {"samples": self.count, "total_us": self.total, "min_us": self.minimum,
                "max_us": self.maximum, "counts": self.counts[:]}
