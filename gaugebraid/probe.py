from threading import Lock

from .faults import conflict
from .receipt import Receipt, previous_if_repeated
from .windows import Windows


class Probe:
    def __init__(self, name):
        self.name = name
        self.last = None
        self.windows = Windows()
        self.accepted_samples = 0
        self.lock = Lock()

    def submit(self, batch, ticket, journal):
        with self.lock:
            replay = previous_if_repeated(self.last, batch)
            if replay is not None:
                return replay
            edition = ticket.edition
            if len(batch.samples) > edition.profile.max_samples:
                raise conflict("profile_batch_limit", "批段超过接纳时的单批上限")
            self.windows.preflight(batch.samples)
            marker = journal.append(self.name, batch, edition)
            self.windows.merge(batch.samples)
            # 只有真正接纳的批段才推进已接纳样本数；重投与被拒批段不计数。
            self.accepted_samples += len(batch.samples)
            self.last = Receipt(batch.sequence, batch.digest, len(batch.samples), edition.revision, marker)
            return self.last.view()

    def advance(self, value):
        with self.lock:
            return self.windows.advance(value)

    def read(self):
        with self.lock:
            return {"probe": self.name, "last": self.last.view() if self.last else None,
                    "accepted_samples": self.accepted_samples, **self.windows.view()}
