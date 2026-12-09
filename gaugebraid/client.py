from json import loads
from time import monotonic
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from .batches import json_bytes
from .routes import PREFIX


class Client:
    def __init__(self, origin):
        self.origin = origin.rstrip("/")

    def exchange(self, path, data=None, *, raw=False):
        request = Request(f"{self.origin}{path if raw else PREFIX + path}",
                          data=None if data is None else json_bytes(data),
                          headers={"Content-Type": "application/json"} if data is not None else {})
        started = monotonic()
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            contents = response.read()
            return response.status, contents if raw else loads(contents), 1000 * (monotonic() - started)

    def get(self, path):
        status, data, _ = self.exchange(path)
        if status != 200:
            raise RuntimeError((status, data))
        return data

    def tune(self, mode, inflight=6, size=512):
        expected = self.get("/live")["edition"]["revision"]
        return self.exchange("/publish", {"expected": expected,
                                          "profile": {"mode": mode, "max_inflight": inflight, "max_samples": size}})

    def retention(self, kib, expected=None):
        if expected is None:
            expected = self.get("/medium")["retention_revision"]
        return self.exchange("/medium/retention", {"expected": expected, "kib": kib})

    def frame(self, number):
        return self.exchange(f"/evidence/frames/{number}")
