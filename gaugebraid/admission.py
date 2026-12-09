from collections import Counter, deque
from contextlib import contextmanager
from dataclasses import dataclass
from http import HTTPStatus
from threading import Lock
from time import monotonic_ns

from .faults import Rejected
from .timeline import Timeline


@dataclass(slots=True)
class Ticket:
    key: int
    probe: str
    sequence: int
    received_ns: int
    edition: object
    evidence_frame: int | None = None

    def view(self):
        return {"probe": self.probe, "sequence": self.sequence,
                "revision": self.edition.revision, "age_us": (monotonic_ns()-self.received_ns)//1000}


@dataclass(slots=True)
class Cutover:
    """一次实际代次变更对旧代次在途接单的排空记账。"""

    revision: int
    action: str
    from_revision: int
    from_mode: str
    mode: str
    taken: int
    remaining: int
    finished: int = 0
    failed: int = 0
    last_old_frame: int | None = None
    settled_ns: int | None = None

    @property
    def state(self):
        return "settled" if self.remaining == 0 else "draining"

    def note(self, ticket, outcome):
        self.remaining -= 1
        if outcome == "finished":
            self.finished += 1
        else:
            self.failed += 1
        frame = ticket.evidence_frame
        if frame is not None and (self.last_old_frame is None or frame > self.last_old_frame):
            self.last_old_frame = frame
        if self.remaining == 0:
            self.settled_ns = monotonic_ns()

    def view(self):
        result = {"revision": self.revision, "action": self.action,
                  "from_revision": self.from_revision, "from_mode": self.from_mode,
                  "mode": self.mode, "state": self.state,
                  "old_inflight": self.taken, "remaining": self.remaining,
                  "finished": self.finished, "failed": self.failed,
                  "last_old_frame": self.last_old_frame}
        if self.settled_ns is not None:
            result["settled_age_ms"] = max(0, (monotonic_ns() - self.settled_ns) // 1_000_000)
        return result


class Admission:
    def __init__(self, profile):
        self.lock = Lock()
        self.timeline = Timeline(profile)
        self.active = {}
        self.outcomes = Counter()
        self.serial = 0
        self.cutovers = deque(maxlen=24)
        self.draining = {}

    @contextmanager
    def take(self, probe, batch):
        with self.lock:
            edition = self.timeline.current
            if len(self.active) >= edition.profile.max_inflight:
                self.outcomes["busy"] += 1
                raise Rejected(HTTPStatus.TOO_MANY_REQUESTS, "intake_busy", "接纳额度已用完")
            key = self.serial
            self.serial += 1
            ticket = Ticket(key, probe, batch.sequence, monotonic_ns(), edition)
            self.active[key] = ticket
        outcome = "failed"
        try:
            yield ticket
            outcome = "finished"
        finally:
            with self.lock:
                del self.active[key]
                self.outcomes[outcome] += 1
                cutover = self.draining.get(ticket.edition.revision)
                if cutover is not None and cutover.state == "draining":
                    cutover.note(ticket, outcome)
                    if cutover.state == "settled":
                        del self.draining[cutover.from_revision]

    def adjust(self, expected, profile=None):
        with self.lock:
            previous = self.timeline.current
            current = self.timeline.change(expected, profile)
            if current["revision"] != previous.revision:
                older = [ticket for ticket in self.active.values()
                         if ticket.edition.revision == previous.revision]
                cutover = Cutover(
                    current["revision"], current["action"], previous.revision,
                    previous.profile.mode, current["profile"]["mode"], len(older), len(older))
                self.cutovers.appendleft(cutover)
                if older:
                    self.draining[previous.revision] = cutover
            return current

    def inspect(self):
        with self.lock:
            return {"edition": self.timeline.current.view(), "history": self.timeline.history(),
                    "active": [ticket.view() for ticket in self.active.values()],
                    "outcomes": dict(self.outcomes),
                    "cutovers": [cutover.view() for cutover in self.cutovers]}
