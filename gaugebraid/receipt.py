from dataclasses import asdict, dataclass

from .faults import conflict


@dataclass(frozen=True, slots=True)
class Receipt:
    sequence: int
    digest: str
    samples: int
    revision: int
    evidence_frame: int | None

    def view(self, replayed=False):
        return {**asdict(self), "replayed": replayed}


def previous_if_repeated(last, batch):
    expected = last.sequence + 1 if last else 1
    if batch.sequence == expected:
        return None
    if last and batch.sequence == last.sequence and batch.digest == last.digest:
        return last.view(replayed=True)
    raise conflict("sequence_conflict", f"此探针当前等待序号 {expected}")
