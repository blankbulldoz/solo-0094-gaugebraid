import hashlib
from threading import Lock

from .batches import json_bytes
from .faults import conflict
from .journal import LocatedFrame, QuietFrame, RotatedFrame, Unobserved
from .receipt import Receipt, previous_if_repeated
from .windows import Windows


def frame_digest(row):
    """Digest of the samples exactly as the raw evidence frame carries them."""
    return hashlib.sha256(json_bytes(row["samples"])).hexdigest()


def _evidence(entry, scope):
    if isinstance(entry, LocatedFrame):
        state, frame, revision, samples = "retained", entry.frame, entry.revision, entry.samples
        digest_available = True
    elif isinstance(entry, RotatedFrame):
        state, frame, revision, samples = "rotated", entry.frame, entry.revision, entry.samples
        digest_available = False
    elif isinstance(entry, QuietFrame):
        state, frame, revision, samples = "never_written", None, entry.revision, entry.samples
        digest_available = False
    else:
        state, frame, revision, samples = "unobserved", None, None, None
        digest_available = False
    return {"state": state, "frame": frame, "revision": revision, "samples": samples,
            "digest_available": digest_available,
            "retained_frames": scope["retained_frames"],
            "known_sequences": scope["known_sequences"],
            "frames_written": scope["frames_written"], "segments": scope["segments"],
            "writable": scope["writable"]}


class Probe:
    def __init__(self, name):
        self.name = name
        self.last = None
        self.windows = Windows()
        self.lock = Lock()

    def submit(self, batch, ticket, journal):
        with self.lock:
            replay = previous_if_repeated(self.last, batch)
            if replay is not None:
                return replay
            edition = ticket.edition
            if len(batch.samples) > edition.profile.max_samples:
                raise conflict("profile_batch_limit", "批段超过接纳时的单批上限")
            self.windows.preflight(batch.samples)
            marker = journal.append(self.name, batch, edition)
            self.windows.merge(batch.samples)
            self.last = Receipt(batch.sequence, batch.digest, len(batch.samples), edition.revision, marker)
            return self.last.view()

    def advance(self, value):
        with self.lock:
            return self.windows.advance(value)

    def read(self):
        with self.lock:
            return {"probe": self.name, "last": self.last.view() if self.last else None,
                    **self.windows.view()}

    def handoff(self, batch, journal):
        """Read-only: decide whether this payload may be treated as already accepted.

        The probe cursor is authoritative for ``next_sequence``. A batch at the
        cursor is decided from the latest receipt. An older sequence is decided
        only by re-reading its original raw frame from a still-retained segment
        and re-digesting the samples it carries. Once that frame has rotated
        out, or was never written under ``quiet``, the payload cannot be
        matched against anything: the answer is ``unknown`` with the sequence
        still known to have been accepted from the cursor, and with the scope
        of what remains readable. Nothing is written: no receipt, window,
        ticket or frame number changes.
        """
        with self.lock:
            last = self.last
            scope = journal.scope(self.name, batch.sequence)
            entry = scope["entry"]
            next_sequence = last.sequence + 1 if last else 1
            older_retained = (last is not None and batch.sequence < last.sequence
                              and isinstance(entry, LocatedFrame))
            raw = journal.read_frame(entry) if older_retained else None
            raw_ok = raw is not None and raw.get("sequence") == batch.sequence

            def answer(verdict, basis, accepted, sequence_accepted, payload_match,
                       evidence=None):
                return {"probe": self.name, "sequence": batch.sequence, "digest": batch.digest,
                        "verdict": verdict, "basis": basis, "accepted": accepted,
                        "sequence_accepted": sequence_accepted, "payload_match": payload_match,
                        "next_sequence": next_sequence,
                        "last": last.view() if last else None,
                        "evidence": evidence or _evidence(entry, scope)}

            if last is None:
                if batch.sequence == 1:
                    return answer("awaited", "awaited", False, None, None)
                return answer("ahead", "ahead", False, None, None)
            if batch.sequence == last.sequence:
                if batch.digest == last.digest:
                    return answer("accepted", "receipt", True, True, True)
                return answer("conflict", "receipt_conflict", False, True, False)
            if batch.sequence > last.sequence:
                if batch.sequence == next_sequence:
                    return answer("awaited", "awaited", False, False, None)
                return answer("ahead", "ahead", False, False, None)
            if isinstance(entry, LocatedFrame):
                unreadable = {**_evidence(entry, scope), "state": "unreadable",
                              "digest_available": False}
                if not raw_ok:
                    # The cursor proves this sequence was accepted; only the
                    # payload cannot be matched while its frame is unreadable.
                    return answer("unknown", "frame_unreadable", None, True, None, unreadable)
                if frame_digest(raw) == batch.digest:
                    return answer("accepted", "retained_frame", True, True, True)
                return answer("conflict", "retained_conflict", False, True, False)
            if isinstance(entry, RotatedFrame):
                return answer("unknown", "frame_rotated", None, True, None)
            if isinstance(entry, QuietFrame):
                return answer("unknown", "no_raw_frame", None, True, None)
            if isinstance(entry, Unobserved):
                # Below the recorded oldest sequence nothing proves acceptance.
                return answer("unknown", "out_of_scope", None, None, None)
            return answer("unknown", "not_observed", None, True, None)
