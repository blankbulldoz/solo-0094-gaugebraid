from collections import OrderedDict
from dataclasses import dataclass
from http import HTTPStatus
from json import loads
from pathlib import Path
from tempfile import mkdtemp
from threading import Lock

from .faults import Rejected
from .frames import encode_frame
from .segment import append_frame, retained_tail

TRACK = 8192


@dataclass(frozen=True, slots=True)
class LocatedFrame:
    """An accepted batch whose raw frame is still readable in a live segment."""

    frame: int
    path: Path
    offset: int
    length: int
    revision: int
    samples: int


@dataclass(frozen=True, slots=True)
class RotatedFrame:
    """An accepted frame whose segment has since rotated away."""

    frame: int
    revision: int
    samples: int


@dataclass(frozen=True, slots=True)
class QuietFrame:
    """An acceptance that never left a raw frame because evidence was off."""

    revision: int
    samples: int


@dataclass(frozen=True, slots=True)
class Unobserved:
    """A sequence outside the trail's recorded scope."""


class Journal:
    def __init__(self, directory, ceiling):
        directory.mkdir(parents=True, exist_ok=True)
        self.root = Path(mkdtemp(prefix="docket-", dir=directory))
        self.ceiling = ceiling
        self.lock = Lock()
        self.index_lock = Lock()
        self.next_frame = 1
        self.paths: list[Path] = []
        self.length = 0
        self.written = 0
        self.disabled = False
        # (probe, sequence) -> LocatedFrame | RotatedFrame | QuietFrame.
        # The handoff check decides from raw bytes only while the frame can be
        # read back; outside that window it reports that it cannot decide.
        self.trail: OrderedDict[tuple[str, int], object] = OrderedDict()
        self.by_path: dict[Path, list[tuple[str, int]]] = {}

    def _trim(self):
        while len(self.trail) > TRACK:
            self.trail.popitem(last=False)

    def _mark(self, source, sequence, marker):
        with self.index_lock:
            self.trail[(source, sequence)] = marker
            self._trim()

    def _keep(self, path, source, sequence, entry):
        with self.index_lock:
            self.trail[(source, sequence)] = entry
            self.by_path.setdefault(path, []).append((source, sequence))
            self._trim()

    def _retire(self, path):
        with self.index_lock:
            for key in self.by_path.pop(path, ()):
                marker = self.trail.get(key)
                if isinstance(marker, LocatedFrame):
                    self.trail[key] = RotatedFrame(marker.frame, marker.revision, marker.samples)
            path.unlink()

    def append(self, source, batch, edition):
        mode = edition.profile.mode
        if mode == "quiet":
            self._mark(source, batch.sequence, QuietFrame(edition.revision, len(batch.samples)))
            return None
        with self.lock:
            if self.disabled:
                raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "留证介质暂不可写")
            frame = self.next_frame
            content = encode_frame(frame, source, batch, edition.revision)
            rotate = not self.paths or self.length + len(content) > self.ceiling
            path = self.root / f"sheet-{frame:012d}.ndjson" if rotate else self.paths[-1]
            offset = 0 if rotate else self.length
            try:
                append_frame(path, content, mode)
                if rotate and len(self.paths) == 2:
                    self._retire(self.paths[0])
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
            self._keep(path, source, batch.sequence,
                       LocatedFrame(frame, path, offset, len(content), edition.revision,
                                    len(batch.samples)))
            return frame

    def read_frame(self, entry):
        """Load the raw frame from its retained segment; verify it is the same one.

        Runs without the writer lock: a live segment only ever grows at its end,
        so a previously recorded ``(offset, length)`` stays byte-identical. If
        the segment rotated away between lookup and read the file is gone and
        the caller reports that the frame is no longer readable.
        """
        try:
            with entry.path.open("rb") as stream:
                stream.seek(entry.offset)
                line = stream.read(entry.length)
        except OSError:
            return None
        if len(line) != entry.length or not line.endswith(b"\n"):
            return None
        try:
            row = loads(line)
        except ValueError:
            return None
        if row.get("frame") != entry.frame:
            return None
        return row

    def scope(self, source, sequence):
        """Trail entry for one batch plus the evidence scope still knowable for it.

        Deliberately does not take the writer lock: a concurrent intake holds it
        across fsync, and a handoff query must not queue behind a medium write.
        The index lock alone keeps the trail and the counters consistent.
        """
        with self.index_lock:
            keys = [seq for src, seq in self.trail if src == source]
            frames = [marker.frame for (src, _), marker in self.trail.items()
                      if src == source and isinstance(marker, LocatedFrame)]
            entry = self.trail.get((source, sequence), Unobserved())
            return {"entry": entry,
                    "retained_frames": [min(frames), max(frames)] if frames else None,
                    "known_sequences": [min(keys), max(keys)] if keys else None,
                    "frames_written": self.next_frame - 1, "segments": len(self.paths),
                    "writable": not self.disabled}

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
