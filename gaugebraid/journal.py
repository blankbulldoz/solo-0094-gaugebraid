from http import HTTPStatus
from pathlib import Path
from tempfile import mkdtemp
from threading import Lock

from .faults import Rejected
from .frames import encode_frame
from .segment import append_frame, retained_tail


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
        self.sync_calls = 0
        self.disabled = False

    def append(self, source, batch, edition):
        mode = edition.profile.mode
        if mode == "quiet":
            return None
        with self.lock:
            if self.disabled:
                raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "留证介质暂不可写")
            frame = self.next_frame
            content = encode_frame(frame, source, batch, edition.revision)
            rotate = not self.paths or self.length + len(content) > self.ceiling
            path = self.root / f"sheet-{frame:012d}.ndjson" if rotate else self.paths[-1]
            try:
                syncs = append_frame(path, content, mode)
                self.sync_calls += syncs
                if rotate and len(self.paths) == 2:
                    self.paths[0].unlink()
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
                self.paths = [*self.paths[-1:], path]
                self.length = 0
            self.next_frame += 1
            self.length += len(content)
            self.written += len(content)
            return frame

    def metrics(self):
        with self.lock:
            return {"bytes_written": self.written, "frames_written": self.next_frame - 1,
                    "segments": len(self.paths), "segment_budget": self.ceiling,
                    "sync_calls": self.sync_calls, "writable": not self.disabled}

    def tail(self, limit):
        with self.lock:
            rows = []
            for path in reversed(self.paths):
                rows = retained_tail(path, limit - len(rows)) + rows
                if len(rows) == limit:
                    break
            return {"frames": rows, "last_frame": self.next_frame - 1}
