from collections import deque
from dataclasses import dataclass

from .faults import conflict
from .profile import Profile


@dataclass(frozen=True, slots=True)
class Edition:
    revision: int
    profile: Profile
    action: str

    def view(self):
        return {"revision": self.revision, "profile": self.profile.view(), "action": self.action}


class Timeline:
    """Access is serialized by the same control lock used for admissions."""

    def __init__(self, profile):
        self.editions = deque([Edition(1, profile, "startup")], maxlen=24)

    @property
    def current(self):
        return self.editions[-1]

    def change(self, expected, profile=None):
        if expected != self.current.revision:
            raise conflict("stale_revision", "当前代次已变化，请刷新")
        if profile is None:
            if len(self.editions) < 2:
                raise conflict("no_previous", "没有可复原的策略")
            profile, action = self.editions[-2].profile, "restore"
        else:
            action = "publish"
        if profile != self.current.profile:
            self.editions.append(Edition(expected + 1, profile, action))
        return self.current.view()

    def history(self):
        return [edition.view() for edition in reversed(self.editions)]
