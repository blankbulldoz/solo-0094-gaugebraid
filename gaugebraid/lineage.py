from collections import deque
from dataclasses import dataclass

# 每个探针只在进程内保留有限的原始留证账目；更早的条目与被轮出的片一样
# 只能以“证据不足”回答，不影响磁盘上最近两个留证片的语义。
MAX_LINEAGE = 8192


@dataclass(slots=True)
class LineageEntry:
    """探针原始提交顺序上的一条接单记录。

    frame 为 None 表示该批段在 quiet 档位接纳，没有原始帧；segment 为留证
    片文件名，rotated 表示该片已在轮转中删除。rotated 只在 Journal 锁内改写。
    """

    sequence: int
    frame: int | None
    revision: int
    segment: str | None
    samples: int
    rotated: bool = False


class LineageLedger:
    def __init__(self):
        self.probes: dict[str, deque] = {}

    def record(self, probe, entry):
        rows = self.probes.get(probe)
        if rows is None:
            rows = deque(maxlen=MAX_LINEAGE)
            self.probes[probe] = rows
        rows.append(entry)

    def mark_rotated(self, segment_name):
        for rows in self.probes.values():
            for entry in rows:
                if entry.segment == segment_name:
                    entry.rotated = True

    def rows(self, probe):
        rows = self.probes.get(probe)
        return () if rows is None else tuple(rows)
