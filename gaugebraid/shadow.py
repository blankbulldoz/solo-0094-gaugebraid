"""在线对照：对正式路径实际接纳的批段，按候选档位单独写证并留可核对的台账。

对照拥有完全独立的状态：独立目录、独立帧号、独立预算与独立记账，
不参与正式留证的片段轮转、回执、分布或接纳额度。候选写证由场次专属的
工作线程执行，正式接单线程只入队，客户端延迟不承担候选介质的同步开销。
"""

from dataclasses import dataclass, field
from pathlib import Path
from queue import Empty, Queue
from tempfile import mkdtemp
from threading import Lock, Thread
from time import monotonic_ns

from .faults import conflict, invalid
from .frames import encode_frame
from .profile import MODES
from .sample import integer
from .segment import append_observed, retained_tail

MIN_BUDGET_KIB = 64
MAX_BUDGET_KIB = 64 * 1024
MAX_HISTORY = 12
STOP_MODES = ("finish", "cancel")
_SENTINEL = object()


def compress_ranges(sequences):
    """把序号集合压缩成连续闭区间列表，用于交代未获得候选结果的范围。"""
    ordered = sorted(sequences)
    ranges = []
    for value in ordered:
        if ranges and value == ranges[-1][1] + 1:
            ranges[-1][1] = value
        else:
            ranges.append([value, value])
    return ranges


@dataclass(slots=True)
class ProbeLedger:
    attempted: int = 0
    completed: int = 0
    samples: int = 0
    last_accepted: int = 0
    first_attempted: int | None = None
    last_attempted: int = 0
    missing: set = field(default_factory=set)
    entries: list = field(default_factory=list)


@dataclass(slots=True)
class Session:
    id: int
    candidate_mode: str
    budget_bytes: int
    started_ns: int
    root: Path
    segment: Path
    queue: Queue
    thread: Thread
    probes: dict = field(default_factory=dict)
    next_frame: int = 1
    bytes_written: int = 0
    fsyncs: int = 0
    write_elapsed_ns: int = 0
    running: bool = True
    closing: bool = False
    stop_reason: str | None = None
    stopped_ns: int | None = None

    def ledger(self, probe):
        return self.probes.setdefault(probe, ProbeLedger())

    def state_name(self):
        if not self.running:
            return "stopped"
        return "halted" if self.stop_reason is not None else "running"

    def view(self):
        probes = {}
        for name, ledger in sorted(self.probes.items()):
            completed_sequences = [row["sequence"] for row in ledger.entries]
            probes[name] = {
                "attempted": ledger.attempted,
                "completed": ledger.completed,
                "original_samples": ledger.samples,
                "first_attempted": ledger.first_attempted,
                "last_attempted": ledger.last_attempted,
                "last_accepted": ledger.last_accepted,
                "missing_ranges": compress_ranges(ledger.missing),
                "completed_ranges": compress_ranges(completed_sequences),
                "entries": ledger.entries,
            }
        return {
            "session": self.id,
            "state": self.state_name(),
            "stop_reason": self.stop_reason,
            "candidate_mode": self.candidate_mode,
            "budget_bytes": self.budget_bytes,
            "bytes_written": self.bytes_written,
            "budget_remaining": max(0, self.budget_bytes - self.bytes_written),
            "candidate_frames": self.next_frame - 1,
            "fsyncs": self.fsyncs,
            "write_elapsed_ms": round(self.write_elapsed_ns / 1_000_000, 3),
            "duration_ms": round(((self.stopped_ns or monotonic_ns()) - self.started_ns) / 1_000_000, 3),
            "docket": str(self.root),
            "queued": self.queue.qsize(),
            "probes": probes,
        }


class Observation:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = Lock()
        self.serial = 0
        self.session = None
        self.history = []

    def start(self, body):
        if not isinstance(body, dict) or set(body) != {"candidate_mode", "budget_kib"}:
            raise invalid("body_fields", "开启对照须提交候选档位与候选介质预算")
        mode = body["candidate_mode"]
        if mode not in MODES or mode == "quiet":
            raise invalid("bad_candidate", "候选档位须为会写证的留证档位")
        budget_kib = integer(body["budget_kib"], "budget_kib", MIN_BUDGET_KIB, MAX_BUDGET_KIB)
        with self.lock:
            if self.session is not None and self.session.running:
                raise conflict("observation_running", "已有进行中的在线对照，请先关闭")
            self.serial += 1
            directory = Path(mkdtemp(prefix=f"observe-{self.serial}-", dir=self.root))
            queue = Queue()
            session = Session(self.serial, mode, budget_kib * 1024, monotonic_ns(),
                              directory, directory / "candidate.ndjson", queue, None)
            session.thread = Thread(target=self._worker, args=(session,), name=f"observe-{self.serial}", daemon=True)
            self.session = session
            self.history = [*self.history[-MAX_HISTORY + 1:], session]
            session.thread.start()
            return session.view()

    def stop(self, body):
        if not isinstance(body, dict) or (body and (set(body) != {"mode"} or body["mode"] not in STOP_MODES)):
            raise invalid("body_fields", "关闭方式须为 finish 或 cancel")
        mode = body.get("mode", "finish")
        with self.lock:
            session = self._require_running()
            if mode == "cancel" and session.stop_reason is None:
                session.stop_reason = "operator_cancel"
                self._drain_queue(session)
            session.closing = True
            queue, thread = session.queue, session.thread
        # 锁外等待工作线程把已入队的候选写证处理完，避免阻塞正式接单路径
        queue.join()
        queue.put(_SENTINEL)
        thread.join(timeout=5)
        if thread.is_alive():
            raise conflict("observation_busy", "对照工作线程未能在时限内退出，请稍后重试")
        with self.lock:
            if session.running:
                self._finalize(session, "completed" if session.stop_reason is None else session.stop_reason)
            return session.view()

    def observe(self, source, batch, revision, official_frame, samples_count):
        """只在正式接纳成功后调用；任何对照侧问题都在内部消化，绝不影响正式接单。"""
        item = (source, batch, revision, official_frame, samples_count)
        with self.lock:
            session = self.session
            if session is None or not session.running or session.closing:
                return
            ledger = session.ledger(source)
            ledger.attempted += 1
            if ledger.first_attempted is None:
                ledger.first_attempted = batch.sequence
            ledger.last_attempted = batch.sequence
            ledger.last_accepted = batch.sequence
            if session.stop_reason is not None:
                ledger.missing.add(batch.sequence)
                return
            session.queue.put(item)

    def _worker(self, session):
        while True:
            item = session.queue.get()
            try:
                if item is _SENTINEL:
                    return
                source, batch, revision, official_frame, samples_count = item
                with self.lock:
                    ledger = session.ledger(source)
                    if session.stop_reason is not None:
                        ledger.missing.add(batch.sequence)
                        continue
                    if session.bytes_written >= session.budget_bytes:
                        session.stop_reason = "medium_full"
                        ledger.missing.add(batch.sequence)
                        continue
                    frame = session.next_frame
                content = encode_frame(frame, source, batch, revision)
                try:
                    work = append_observed(session.segment, content, session.candidate_mode)
                except OSError:
                    with self.lock:
                        session.stop_reason = "candidate_io_error"
                        session.ledger(source).missing.add(batch.sequence)
                    continue
                with self.lock:
                    session.next_frame += 1
                    session.bytes_written += work["bytes"]
                    session.fsyncs += work["fsyncs"]
                    session.write_elapsed_ns += work["elapsed_ns"]
                    ledger.completed += 1
                    ledger.samples += samples_count
                    ledger.entries.append({
                        "probe": source,
                        "sequence": batch.sequence,
                        "candidate_frame": frame,
                        "official_frame": official_frame,
                        "revision": revision,
                        "samples": samples_count,
                        "digest": batch.digest,
                        "fsyncs": work["fsyncs"],
                        "frame_bytes": work["bytes"],
                    })
                    if session.bytes_written >= session.budget_bytes and session.stop_reason is None:
                        session.stop_reason = "medium_full"
            finally:
                session.queue.task_done()

    def _drain_queue(self, session):
        while True:
            try:
                item = session.queue.get_nowait()
            except Empty:
                return
            try:
                if item is not _SENTINEL:
                    session.ledger(item[0]).missing.add(item[1].sequence)
            finally:
                session.queue.task_done()

    def _finalize(self, session, reason):
        session.running = False
        if session.stop_reason is None:
            session.stop_reason = reason
        session.stopped_ns = monotonic_ns()
        for ledger in session.probes.values():
            completed = {row["sequence"] for row in ledger.entries}
            for sequence in range(ledger.first_attempted, ledger.last_attempted + 1):
                if sequence not in completed:
                    ledger.missing.add(sequence)

    def _require_running(self):
        if self.session is None or not self.session.running:
            raise conflict("no_observation", "当前没有进行中的在线对照")
        return self.session

    def report(self, session_id=None):
        with self.lock:
            session = self._select(session_id)
            if session is None:
                return {"state": "idle", "session": None,
                        "history": [item.id for item in self.history]}
            return session.view()

    def evidence(self, session_id, limit):
        with self.lock:
            session = self._select(session_id)
            if session is None:
                raise conflict("no_observation", "没有可读取的在线对照台账")
            rows = retained_tail(session.segment, limit) if session.segment.exists() else []
            return {"session": session.id, "state": session.state_name(),
                    "frames": rows, "last_frame": session.next_frame - 1}

    def _select(self, session_id):
        if session_id is None:
            return self.session if self.session is not None else (self.history[-1] if self.history else None)
        for session in self.history:
            if session.id == session_id:
                return session
        raise conflict("unknown_observation", "没有该在线对照场次")

    def inspect(self):
        with self.lock:
            if self.session is None:
                return {"state": "idle", "session": None}
            view = self.session.view()
            return {"state": view["state"], "session": view["session"],
                    "stop_reason": view["stop_reason"],
                    "candidate_mode": view["candidate_mode"],
                    "candidate_frames": view["candidate_frames"],
                    "bytes_written": view["bytes_written"],
                    "budget_bytes": view["budget_bytes"]}
