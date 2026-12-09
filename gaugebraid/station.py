from .admission import Admission
from .batches import Batch
from .journal import Journal
from .process import Process
from .registry import Registry
from .shadow import Observation


class Station:
    def __init__(self, profile, root, ceiling):
        self.registry = Registry()
        self.admission = Admission(profile)
        self.journal = Journal(root, ceiling)
        self.observation = Observation(self.journal.root.parent / "observation")
        self.process = Process()

    def accept(self, name, payload):
        probe = self.registry.find(name)
        batch = Batch.decode(payload)
        with self.admission.take(name, batch) as ticket:
            receipt = probe.submit(batch, ticket, self.journal)
        if not receipt.get("replayed"):
            # 正式接纳已落账后再做候选写证；对照侧失败不外抛，正式结果不被改写。
            self.observation.observe(name, batch, ticket.edition.revision,
                                     receipt["evidence_frame"], receipt["samples"])
        return receipt

    def snapshot(self):
        return {"process": self.process.read(), "probes": self.registry.names(),
                "observation": self.observation.inspect(), **self.admission.inspect()}
