"""一次性双探针拍窗核对。

两路探针在同一服务时点取一致快照，按拍窗并排呈现各自的操作分布，
并把每个拍窗归入可核对（已封且仍保留）、打开中、已封空窗或已淘汰四类，
避免把仍在变化或已经清理的区间误当作空窗。
"""

from threading import Lock
from time import monotonic_ns

from .faults import invalid
from .sample import MAX_TICK, integer
from .windows import KEPT, WIDTH

# 单次核对最多覆盖的拍窗数量，与一次查询的 96 KiB 正文预算相匹配。
MAX_SPAN = 16

# 合并状态：两路都已封住、仍保留且都没有样本时才是空窗。
COMBINED_SEALED_EMPTY = "sealed_empty"
# 合并状态：两路都已封住且仍保留，可以核对（其中一路无样本时显式给出空操作分布）。
COMBINED_SEALED = "sealed"
# 合并状态：至少一路仍在打开，分布还在变化。
COMBINED_OPEN = "open"
# 合并状态：至少一路已经越过保留边界，拍窗无法再核对。
COMBINED_EVICTED = "evicted"


class Reconcile:
    """在同一服务时点对两个探针做一次成对快照。"""

    def __init__(self, registry):
        self.registry = registry
        self.lock = Lock()

    def compare(self, left_name, right_name, start, span):
        if left_name == right_name:
            raise invalid("reconcile_probe", "核对需要两个不同的探针")
        left = self.registry.find(left_name)
        right = self.registry.find(right_name)
        start = integer(start, "start", 0, MAX_TICK)
        if start % WIDTH:
            raise invalid("reconcile_start", "核对起点必须与拍窗边缘对齐")
        span = integer(span, "span", 1, MAX_SPAN)
        # 整个核对过程持同一把核对锁，并按固定顺序取探针锁，
        # 保证两路快照属于同一个服务时点且不会与接单/封线交错。
        with self.lock:
            served_ns = monotonic_ns()
            ordered = sorted((left, right), key=lambda probe: probe.name)
            with ordered[0].lock, ordered[1].lock:
                left_view = self._snapshot(left, start, span, served_ns)
                right_view = self._snapshot(right, start, span, served_ns)
        rows = [self._row(left_cell, right_cell)
                for left_cell, right_cell in zip(left_view.cells, right_view.cells)]
        return {
            "served_ns": served_ns,
            "width": WIDTH,
            "kept_windows": KEPT,
            "start": start,
            "end": start + WIDTH * span,
            "probes": [left_name, right_name],
            "coverage": {left_name: left_view.coverage, right_name: right_view.coverage},
            "windows": rows,
        }

    def _snapshot(self, probe, start, span, served_ns):
        windows = probe.windows
        rows = windows.rows
        frontier = windows.frontier
        earliest_retained = max(0, frontier - WIDTH * KEPT)
        cells = []
        for offset in range(span):
            window_start = start + offset * WIDTH
            if window_start < earliest_retained:
                state = "evicted"
                operations = None
            elif window_start >= frontier:
                state = "open"
                operations = dict(rows.get(window_start, {})) or None
            else:
                state = "sealed"
                operations = dict(rows.get(window_start, {})) or None
            cells.append(Cell(window_start, window_start + WIDTH, state, operations))
        coverage = {"frontier": frontier, "earliest_retained": earliest_retained,
                    "served_ns": served_ns,
                    "accepted_samples": probe.accepted_samples}
        return Snapshot(coverage, cells)

    def _row(self, left_cell, right_cell):
        states = {left_cell.state, right_cell.state}
        if "evicted" in states:
            combined = COMBINED_EVICTED
        elif "open" in states:
            combined = COMBINED_OPEN
        elif left_cell.operations is None and right_cell.operations is None:
            combined = COMBINED_SEALED_EMPTY
        else:
            combined = COMBINED_SEALED
        return {
            "start": left_cell.start,
            "end": left_cell.end,
            "combined": combined,
            "comparable": combined == COMBINED_SEALED,
            "sides": [self._side(left_cell), self._side(right_cell)],
        }

    def _side(self, cell):
        if cell.state == "evicted":
            return {"state": "evicted", "observed": False, "operations": None}
        if cell.operations is None:
            return {"state": cell.state, "observed": False, "operations": {}}
        return {"state": cell.state, "observed": True,
                "operations": {name: dist.view() for name, dist in cell.operations.items()}}


class Cell:
    __slots__ = ("start", "end", "state", "operations")

    def __init__(self, start, end, state, operations):
        self.start = start
        self.end = end
        self.state = state
        self.operations = operations


class Snapshot:
    __slots__ = ("coverage", "cells")

    def __init__(self, coverage, cells):
        self.coverage = coverage
        self.cells = cells
