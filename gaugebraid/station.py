from .admission import Admission
from .batches import Batch
from .journal import Journal
from .process import Process
from .registry import Registry


class Station:
    def __init__(self, profile, root, sheet_size, budget=None):
        self.registry = Registry()
        self.admission = Admission(profile)
        self.journal = Journal(root, sheet_size, budget)
        self.process = Process()

    def accept(self, name, payload):
        probe = self.registry.find(name)
        batch = Batch.decode(payload)
        with self.admission.take(name, batch) as ticket:
            return probe.submit(batch, ticket, self.journal)

    def snapshot(self):
        return {"process": self.process.read(), "probes": self.registry.names(),
                **self.admission.inspect()}
