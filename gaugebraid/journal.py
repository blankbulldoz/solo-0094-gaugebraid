import os
from dataclasses import dataclass
from http import HTTPStatus
from json import loads
from pathlib import Path
from tempfile import mkdtemp
from threading import Lock

from .faults import Rejected
from .frames import encode_frame
from .segment import append_frame, retained_tail

MIN_RETENTION = 64 * 1024
MAX_RETENTION = 8192 * 1024


@dataclass(slots=True)
class Sheet:
    path: Path
    first_frame: int
    last_frame: int
    length: int


class Journal:
    """Rolling NDJSON evidence with an in-place adjustable retained-byte budget.

    ``sheet_size`` is the configured per-sheet rotation size; a frame never
    crosses a sheet. ``ceiling`` is the instance-wide budget on the logical
    bytes of every retained sheet. While the budget sits below the configured
    sheet size, new sheets rotate at the budget boundary, so every sheet is
    born small enough to fit. Tightening below the size of the sheet already
    on the volume compacts that sheet once at frame boundaries (whole frames
    are rewritten into a fresh sheet, never split) so the new bound takes
    effect immediately. Oldest sheets are reclaimed first; rotated frames
    never return, even after the budget is loosened again.
    """

    def __init__(self, directory, sheet_size, budget=None):
        directory.mkdir(parents=True, exist_ok=True)
        self.root = Path(mkdtemp(prefix="docket-", dir=directory))
        self.sheet_size = sheet_size
        self.ceiling = sheet_size * 2 if budget is None else budget
        self.retention_revision = 0
        self.lock = Lock()
        self.next_frame = 1
        self.sheets: list[Sheet] = []
        self.evicted_until = 0
        self.written = 0
        self.disabled = False

    @property
    def rotation_limit(self):
        return min(self.sheet_size, self.ceiling)

    def append(self, source, batch, edition):
        mode = edition.profile.mode
        if mode == "quiet":
            return None
        with self.lock:
            if self.disabled:
                raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "留证介质暂不可写")
            frame = self.next_frame
            content = encode_frame(frame, source, batch, edition.revision)
            rotate = not self.sheets or self.sheets[-1].length + len(content) > self.rotation_limit
            path = self.root / f"sheet-{frame:012d}.ndjson" if rotate else self.sheets[-1].path
            try:
                append_frame(path, content, mode)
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
                self.sheets.append(Sheet(path, frame, frame, 0))
            sheet = self.sheets[-1]
            sheet.last_frame = frame
            sheet.length += len(content)
            self.next_frame += 1
            self.written += len(content)
            self._enforce_budget()
            return frame

    def resize(self, expected, ceiling):
        with self.lock:
            if expected != self.retention_revision:
                raise Rejected(HTTPStatus.CONFLICT, "stale_retention", "保留量代次已变化，请刷新")
            if ceiling != self.ceiling:
                self.ceiling = ceiling
                self.retention_revision += 1
                self._enforce_budget()
            return self._metrics_locked()

    def _enforce_budget(self):
        """Reclaim oldest whole sheets, then compact the last one if needed.

        At most two sheets are ever retained, matching the baseline rollover.
        The minimum budget (64 KiB) always exceeds the largest legal frame,
        so the trailing sheet can always be compacted down to a non-empty
        prefix of whole frames that fits.
        """
        while len(self.sheets) > 1 and self.retained_locked() > self.ceiling:
            self._remove(self.sheets.pop(0))
        if self.sheets and self.sheets[-1].length > self.ceiling:
            self._compact(self.sheets[-1])
        if self.sheets:
            self.evicted_until = max(self.evicted_until, self.sheets[0].first_frame - 1)

    def _compact(self, sheet):
        kept = []
        total = 0
        try:
            with sheet.path.open("rb") as stream:
                lines = stream.readlines()
            for line in reversed(lines):
                if total + len(line) > self.ceiling:
                    break
                kept.append(line)
                total += len(line)
            if not kept or len(kept) == len(lines):
                return
            kept.reverse()
            first_mark = loads(kept[0])["frame"]
            target = self.root / f"sheet-{first_mark:012d}.ndjson"
            with target.open("wb", buffering=0) as out:
                for line in kept:
                    view = memoryview(line)
                    while view:
                        written = out.write(view)
                        if not written:
                            raise OSError("empty evidence write")
                        view = view[written:]
                out.flush()
                os.fsync(out.fileno())
            sheet.path.unlink()
        except OSError as error:
            self.disabled = True
            raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "收紧留证片段失败") from error
        sheet.path = target
        sheet.first_frame = first_mark
        sheet.length = total
        self.evicted_until = max(self.evicted_until, first_mark - 1)

    def _remove(self, sheet):
        try:
            sheet.path.unlink()
        except OSError as error:
            self.disabled = True
            raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "未能回收留证片段") from error
        self.evicted_until = max(self.evicted_until, sheet.last_frame)

    def retained_locked(self):
        return sum(sheet.length for sheet in self.sheets)

    def _metrics_locked(self):
        return {"bytes_written": self.written, "bytes_retained": self.retained_locked(),
                "frames_written": self.next_frame - 1,
                "first_retained_frame": self.sheets[0].first_frame if self.sheets else None,
                "frames_evicted": self.evicted_until,
                "segments": len(self.sheets), "segment_budget": self.sheet_size,
                "retention_budget": self.ceiling, "retention_revision": self.retention_revision,
                "writable": not self.disabled}

    def metrics(self):
        with self.lock:
            return self._metrics_locked()

    def tail(self, limit):
        with self.lock:
            rows = []
            for sheet in reversed(self.sheets):
                rows = retained_tail(sheet.path, limit - len(rows)) + rows
                if len(rows) == limit:
                    break
            return {"frames": rows, "last_frame": self.next_frame - 1,
                    "first_retained_frame": self.sheets[0].first_frame if self.sheets else None,
                    "frames_evicted": self.evicted_until}

    def read_frame(self, frame):
        with self.lock:
            if frame < 1 or frame >= self.next_frame:
                raise Rejected(HTTPStatus.NOT_FOUND, "frame_unknown", "该帧号从未写入")
            if frame <= self.evicted_until or not any(
                    sheet.first_frame <= frame <= sheet.last_frame for sheet in self.sheets):
                raise Rejected(HTTPStatus.GONE, "frame_evicted", "该留证帧已被轮转回收，不可再读")
            for sheet in self.sheets:
                if sheet.first_frame <= frame <= sheet.last_frame:
                    try:
                        for line in sheet.path.open("rb"):
                            row = loads(line)
                            if row["frame"] == frame:
                                return row
                    except OSError as error:
                        raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io",
                                       "留证介质暂不可读") from error
        raise Rejected(HTTPStatus.GONE, "frame_evicted", "该留证帧已被轮转回收，不可再读")
