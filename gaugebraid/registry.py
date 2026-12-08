from http import HTTPStatus

from .faults import Rejected
from .probe import Probe

DEFAULT_PROBES = ("rill-a", "rill-b", "rill-c", "shoal-a", "shoal-b", "shoal-c", "bench-x", "bench-y")


class Registry:
    def __init__(self):
        self.probes = {name: Probe(name) for name in DEFAULT_PROBES}

    def find(self, name):
        try:
            return self.probes[name]
        except KeyError:
            raise Rejected(HTTPStatus.NOT_FOUND, "unknown_probe", "没有该探针") from None

    def names(self):
        return list(self.probes)
