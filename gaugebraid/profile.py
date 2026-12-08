from dataclasses import asdict, dataclass

from .batches import MAX_SAMPLES
from .faults import invalid
from .sample import integer

MODES = ("quiet", "bundle", "forensic")


@dataclass(frozen=True, slots=True)
class Profile:
    mode: str = "bundle"
    max_inflight: int = 6
    max_samples: int = MAX_SAMPLES

    @classmethod
    def decode(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {"mode", "max_inflight", "max_samples"}:
            raise invalid("bad_profile", "请提交一份完整的留证策略")
        if raw["mode"] not in MODES:
            raise invalid("bad_mode", "未知的留证档位")
        return cls(raw["mode"], integer(raw["max_inflight"], "max_inflight", 1, 12),
                   integer(raw["max_samples"], "max_samples", 1, MAX_SAMPLES))

    def view(self):
        return asdict(self)
