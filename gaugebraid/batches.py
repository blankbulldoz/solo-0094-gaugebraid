import hashlib
import json
from dataclasses import asdict, dataclass

from .faults import invalid
from .sample import Sample, integer

MAX_SAMPLES = 512


def json_bytes(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


@dataclass(frozen=True, slots=True)
class Batch:
    sequence: int
    samples: tuple[Sample, ...]
    digest: str

    @classmethod
    def decode(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {"sequence", "samples"}:
            raise invalid("bad_batch", "批段须提供 sequence 与 samples")
        sequence = integer(raw["sequence"], "sequence", 1, 2**53 - 1)
        samples = raw["samples"]
        if not isinstance(samples, list) or not 1 <= len(samples) <= MAX_SAMPLES:
            raise invalid("bad_size", f"批段须包含 1 至 {MAX_SAMPLES} 个样本")
        decoded = tuple(Sample.decode(row) for row in samples)
        digest = hashlib.sha256(json_bytes([asdict(sample) for sample in decoded])).hexdigest()
        return cls(sequence, decoded, digest)
