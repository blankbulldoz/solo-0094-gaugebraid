from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from http import HTTPStatus
from threading import Lock
from time import monotonic_ns

from .faults import Rejected
from .timeline import Timeline


@dataclass(frozen=True, slots=True)
class Ticket:
    probe: str
    sequence: int
    received_ns: int
    edition: object

    def view(self):
        return {"probe": self.probe, "sequence": self.sequence,
                "revision": self.edition.revision, "age_us": (monotonic_ns()-self.received_ns)//1000}


class Admission:
    def __init__(self, profile):
        self.lock = Lock()
        self.timeline = Timeline(profile)
        self.active = {}
        self.outcomes = Counter()
        self.serial = 0

    @contextmanager
    def take(self, probe, batch):
        with self.lock:
            edition = self.timeline.current
            if len(self.active) >= edition.profile.max_inflight:
                self.outcomes["busy"] += 1
                raise Rejected(HTTPStatus.TOO_MANY_REQUESTS, "intake_busy", "接纳额度已用完")
            key = self.serial
            self.serial += 1
            ticket = Ticket(probe, batch.sequence, monotonic_ns(), edition)
            self.active[key] = ticket
        outcome = "failed"
        try:
            yield ticket
            outcome = "finished"
        finally:
            with self.lock:
                del self.active[key]
                self.outcomes[outcome] += 1

    def adjust(self, expected, profile=None):
        with self.lock:
            return self.timeline.change(expected, profile)

    def inspect(self):
        with self.lock:
            return {"edition": self.timeline.current.view(), "history": self.timeline.history(),
                    "active": [ticket.view() for ticket in self.active.values()],
                    "outcomes": dict(self.outcomes)}
