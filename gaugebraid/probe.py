from threading import Lock

from .faults import conflict
from .receipt import Receipt, previous_if_repeated
from .windows import Windows


class Probe:
    def __init__(self, name):
        self.name = name
        self.last = None
        self.windows = Windows()
        self.lock = Lock()

    def submit(self, batch, admission, journal):
        # The probe lock spans the whole acceptance, so retries that arrive
        # while an identical batch is still being written queue behind it and
        # then read the committed receipt. They never reserve admission quota:
        # only a fresh, still-unconfirmed sequence is a distinct intake, and
        # conflicts are decided before taking a ticket as well.
        with self.lock:
            replay = previous_if_repeated(self.last, batch)
            if replay is not None:
                return replay
            with admission.take(self.name, batch) as ticket:
                edition = ticket.edition
                if len(batch.samples) > edition.profile.max_samples:
                    raise conflict("profile_batch_limit", "批段超过接纳时的单批上限")
                self.windows.preflight(batch.samples)
                marker = journal.append(self.name, batch, edition)
                self.windows.merge(batch.samples)
                self.last = Receipt(batch.sequence, batch.digest, len(batch.samples), edition.revision, marker)
                return self.last.view()

    def advance(self, value):
        with self.lock:
            return self.windows.advance(value)

    def read(self):
        with self.lock:
            return {"probe": self.name, "last": self.last.view() if self.last else None,
                    **self.windows.view()}
