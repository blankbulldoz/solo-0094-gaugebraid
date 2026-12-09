from http import HTTPStatus
from pathlib import Path
from tempfile import mkdtemp
from threading import Lock

from .faults import Rejected
from .frames import encode_frame
from .lineage import LineageEntry, LineageLedger
from .segment import append_frame, read_frames, retained_tail

CONTEXT_BUDGET = 256 * 1024


class Journal:
    def __init__(self, directory, ceiling):
        directory.mkdir(parents=True, exist_ok=True)
        self.root = Path(mkdtemp(prefix="docket-", dir=directory))
        self.ceiling = ceiling
        self.lock = Lock()
        self.next_frame = 1
        self.paths: list[Path] = []
        self.length = 0
        self.written = 0
        self.disabled = False
        self.lineage = LineageLedger()

    def append(self, source, batch, edition):
        mode = edition.profile.mode
        if mode == "quiet":
            # quiet 下继续接单但不产生原始帧；账目仍记录提交顺序，
            # 这样上下文查阅能把缺口标明为档位关闭而非样本相邻。
            with self.lock:
                self.lineage.record(source, LineageEntry(
                    batch.sequence, None, edition.revision, None, len(batch.samples)))
            return None
        with self.lock:
            if self.disabled:
                raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "留证介质暂不可写")
            frame = self.next_frame
            content = encode_frame(frame, source, batch, edition.revision)
            rotate = not self.paths or self.length + len(content) > self.ceiling
            path = self.root / f"sheet-{frame:012d}.ndjson" if rotate else self.paths[-1]
            try:
                append_frame(path, content, mode)
                retired = None
                if rotate and len(self.paths) == 2:
                    retired = self.paths[0]
                    retired.unlink()
            except OSError as error:
                if rotate:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        self.disabled = True
                else:
                    self.disabled = True
                raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "未能写入原始留证") from error
            if rotate:
                if retired is not None:
                    self.lineage.mark_rotated(retired.name)
                self.paths = [*self.paths[-1:], path]
                self.length = 0
            self.next_frame += 1
            self.length += len(content)
            self.written += len(content)
            self.lineage.record(source, LineageEntry(
                batch.sequence, frame, edition.revision, path.name, len(batch.samples)))
            return frame

    def metrics(self):
        with self.lock:
            return {"bytes_written": self.written, "frames_written": self.next_frame - 1,
                    "segments": len(self.paths), "segment_budget": self.ceiling,
                    "writable": not self.disabled}

    def tail(self, limit):
        with self.lock:
            rows = []
            for path in reversed(self.paths):
                rows = retained_tail(path, limit - len(rows)) + rows
                if len(rows) == limit:
                    break
            return {"frames": rows, "last_frame": self.next_frame - 1}

    def lineage_rows(self, probe):
        with self.lock:
            return self.lineage.rows(probe)

    def read_needed(self, needed, budget=CONTEXT_BUDGET):
        """按帧号读取留证片，全程不超过本次查询的字节预算。

        needed 为 {segment_name: {frame: set(样本下标)}}，空集合表示整帧。
        返回 (frames, read_bytes, budget_exhausted, missing_segments)，frames
        以帧号映射 (帧内容, 该行字节数)。
        """
        with self.lock:
            plan = [(self.root / name, dict(frames)) for name, frames in needed.items()]
        frames = {}
        read_bytes = 0
        exhausted = False
        missing = set()
        for path, wanted in plan:
            if not wanted:
                continue
            try:
                rows, size, exhausted = read_frames(path, wanted, budget - read_bytes)
            except FileNotFoundError:
                # 快照之后该片被轮出：调用方按条目标注轮出缺口。
                missing.add(path.name)
                continue
            read_bytes += size
            frames.update(rows)
            if exhausted:
                break
        return frames, read_bytes, exhausted, missing
