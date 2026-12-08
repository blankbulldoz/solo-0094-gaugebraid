from dataclasses import dataclass

from .faults import invalid

OPERATIONS = ("read", "write", "flush")
MAX_TICK = 2**40 - 1


def integer(value, name, low, high):
    if type(value) is not int or not low <= value <= high:
        raise invalid("bad_integer", f"{name} 必须为 {low} 至 {high} 的整数")
    return value


@dataclass(frozen=True, slots=True)
class Sample:
    tick: int
    operation: str
    micros: int

    @classmethod
    def decode(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {"tick", "operation", "micros"}:
            raise invalid("bad_sample", "样本须提供 tick、operation 与 micros")
        if raw["operation"] not in OPERATIONS:
            raise invalid("bad_operation", "未知的设备操作")
        return cls(integer(raw["tick"], "tick", 0, MAX_TICK), raw["operation"],
                   integer(raw["micros"], "micros", 0, 60_000_000))
