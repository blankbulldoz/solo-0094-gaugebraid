import os
import time
from http import HTTPStatus
from pathlib import Path

from .admission import Admission
from .batches import Batch
from .faults import Rejected
from .journal import Journal
from .process import Process
from .registry import Registry


class DrillGate:
    """演练闸门：仅在显式配置环境变量时启用，默认不产生任何等待。

    GAUGEBRAID_DRILL_GATE 指向一个文件，文件存在时把指定探针（由
    GAUGEBRAID_DRILL_PROBE 给出）的接单保持在接纳之后、写证之前，供在线
    切换演练确定性地保留一笔旧代次在途接单。
    """

    def __init__(self):
        self.path = os.environ.get("GAUGEBRAID_DRILL_GATE")
        self.probe = os.environ.get("GAUGEBRAID_DRILL_PROBE", "")
        self.timeout_ns = int(os.environ.get("GAUGEBRAID_DRILL_TIMEOUT_MS", "30000")) * 1_000_000

    def hold_if_configured(self, probe):
        if not self.path or probe != self.probe:
            return
        gate = Path(self.path)
        deadline = time.monotonic_ns() + self.timeout_ns
        while gate.exists():
            if time.monotonic_ns() >= deadline:
                raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "drill_gate_timeout",
                               "演练闸门等待超时")
            time.sleep(0.005)


class Station:
    def __init__(self, profile, root, ceiling):
        self.registry = Registry()
        self.admission = Admission(profile)
        self.journal = Journal(root, ceiling)
        self.process = Process()
        self.drill = DrillGate()

    def accept(self, name, payload):
        probe = self.registry.find(name)
        batch = Batch.decode(payload)
        with self.admission.take(name, batch) as ticket:
            self.drill.hold_if_configured(name)
            result = probe.submit(batch, ticket, self.journal)
            if not result.get("replayed"):
                ticket.evidence_frame = result["evidence_frame"]
            return result

    def snapshot(self):
        return {"process": self.process.read(), "probes": self.registry.names(),
                **self.admission.inspect()}
