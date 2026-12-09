"""Read-only handoff verification for a probe that reconnected after dropping offline.

The agent supplies the probe, the old sequence and the original batch payload.
The endpoint answers whether that batch may be treated as already accepted and
which sequence comes next. Answers rest on the probe's own cursor, its latest
receipt, or a raw evidence frame that is still retained. Once a frame has
rotated out, or was never written under ``quiet``, the endpoint says it cannot
decide and reports the scope of what is still knowable.

Each case here is checked ``ROUNDS`` times while an independent source keeps
delivering, and must stay stable at a client-side p95 under ``P95_LIMIT_MS``.
"""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from threading import Barrier

from .demo import batch

PROBE = "bench-x"
SOURCE = "bench-y"
ROUTE = f"/probes/{PROBE}/handoff"
ROUNDS = 30
P95_LIMIT_MS = 80.0
SIZE = 512
# The independent source delivers accepted batches continuously for the whole
# run. It uses one-sample payloads so the two rotating segments keep the 512
# sample frame under check; that is exactly the "old evidence still retained"
# condition. The rotated case forces its own rotation with full-size batches.
SMALL = 1


def nudge(payload):
    """Same sequence, different payload: flip the last sample's latency."""
    rows = [dict(row) for row in payload["samples"]]
    rows[-1]["micros"] = (rows[-1]["micros"] + 1) % (60_000_000 + 1)
    return {"sequence": payload["sequence"], "samples": rows}


def verify(client, payload, expected, evidence=None):
    status, body, elapsed = client.exchange(ROUTE, payload)
    if status != 200:
        raise RuntimeError(f"交接核验应返回 200，实际 {status}: {body}")
    mismatch = {key: (value, body[key]) for key, value in expected.items() if body[key] != value}
    mismatch.update({f"evidence.{key}": (value, body["evidence"][key])
                     for key, value in (evidence or {}).items()
                     if body["evidence"][key] != value})
    if mismatch:
        raise RuntimeError(f"交接核验不符 {mismatch}: {body}")
    return body, elapsed


def admit(client, probe, sequence, *, samples=SIZE):
    status, receipt, _ = client.exchange(f"/probes/{probe}/batches", batch(sequence, samples))
    if status != 201:
        raise RuntimeError(f"{probe} 批段 {sequence} 未被接纳 {status}: {receipt}")
    return receipt


def prepare(client, sequences):
    """Send full 512-sample batches to the probe under test."""
    return [admit(client, PROBE, sequence) for sequence in sequences]


def load(client, cases):
    """Check every case ``ROUNDS`` times while the other source keeps delivering.

    ``cases`` maps a label to ``(payload, expected_fields, expected_evidence)``.
    The number of frames the independent source added is left on ``load.frame_gain``.
    """
    last = client.get(f"/probes/{SOURCE}")["last"]
    first = last["sequence"] + 1 if last else 1
    durations = {label: [] for label in cases}
    verdicts = {label: Counter() for label in cases}
    lines = {label: set() for label in cases}
    barrier = Barrier(2)

    def producer():
        barrier.wait(timeout=10)
        for sequence in range(first, first + ROUNDS + 1):
            admit(client, SOURCE, sequence, samples=SMALL)

    def verifier():
        barrier.wait(timeout=10)
        for _ in range(ROUNDS):
            for label, (payload, expected, evidence) in cases.items():
                body, elapsed = verify(client, payload, expected, evidence)
                durations[label].append(elapsed)
                verdicts[label][(body["verdict"], body["basis"])] += 1
                lines[label].add((body["verdict"], body["basis"], body["accepted"],
                                  body["sequence_accepted"], body["payload_match"],
                                  body["next_sequence"]))

    with ThreadPoolExecutor(max_workers=2) as pool:
        for job in [pool.submit(producer), pool.submit(verifier)]:
            job.result()
    load.frame_gain = client.get(f"/probes/{SOURCE}")["last"]["sequence"] - first + 1
    report = {label: {"checks": len(durations[label]),
                      "verdicts": {f"{verdict}/{basis}": count
                                   for (verdict, basis), count in verdicts[label].items()},
                      "p95_ms": percentile(durations[label]),
                      "worst_ms": round(max(durations[label]), 3)}
              for label in cases}
    for label, row in report.items():
        if row["checks"] != ROUNDS:
            raise RuntimeError(f"{label}: 交接核验次数不足")
        if len(lines[label]) != 1:
            raise RuntimeError(f"{label}: 核验结论不稳定 {sorted(lines[label])}")
        if row["p95_ms"] > P95_LIMIT_MS:
            raise RuntimeError(f"{label}: 交接核验 p95 超过 {P95_LIMIT_MS} ms: {row['p95_ms']}")
        row["p95_ok"] = True
        row["limit_ms"] = P95_LIMIT_MS
    return report


def percentile(durations):
    ordered = sorted(durations)
    return round(ordered[ceil(len(ordered) * .95) - 1], 3)


def fingerprint(client):
    """Facts about this probe that must only move on a real intake."""
    probe = client.get(f"/probes/{PROBE}")
    return {"last": probe["last"], "windows": probe["windows"], "frontier": probe["frontier"],
            "frames_written": client.get("/medium")["frames_written"]}


def unchanged(before, after, label, written_by_other):
    """The only frame advance allowed here belongs to the independent source."""
    if {key: before[key] for key in ("last", "windows", "frontier")} != \
            {key: after[key] for key in ("last", "windows", "frontier")}:
        raise RuntimeError(f"{label}: 交接核验改动了接单回执或拍窗分布")
    if after["frames_written"] - before["frames_written"] != written_by_other:
        raise RuntimeError(f"{label}: 交接核验写入了额外留证帧")


def publish(client, mode, *, inflight=6, samples=SIZE):
    status, edition, _ = client.tune(mode, inflight, samples)
    if status != 200:
        raise RuntimeError(f"无法发布 {mode}: {edition}")
    return edition


def retained_sequences(client):
    tail = client.get("/evidence?limit=16")["frames"]
    return {row["sequence"]: row for row in tail if row["probe"] == PROBE}


def state_of(client, sequence):
    """Evidence state for one old sequence, using its deterministic payload."""
    status, body, _ = client.exchange(ROUTE, batch(sequence, SIZE))
    if status != 200:
        raise RuntimeError(f"交接核验应返回 200，实际 {status}: {body}")
    return body


def find_retained_older(client, cursor, limit=200):
    """Walk back from the cursor for an older batch whose raw frame is readable."""
    scope = state_of(client, cursor - 1)["evidence"]
    low = (scope["known_sequences"] or [1])[0]
    for sequence in range(cursor - 1, max(low - 1, cursor - 1 - limit), -1):
        body = state_of(client, sequence)
        if body["evidence"]["state"] == "retained":
            return sequence, body
    raise RuntimeError("没有更早的可读留证批段可供先复核再轮出")


def tail_frames(client):
    return client.get("/evidence?limit=16")["frames"]


def case_bundle(client):
    """Bundle: decide the latest receipt and one already covered by the next batch."""
    publish(client, "bundle")
    start = (client.get(f"/probes/{PROBE}")["last"] or {}).get("sequence", 0)
    stop = start + 40
    payloads = {sequence: batch(sequence, SIZE) for sequence in range(start + 1, stop + 1)}
    prepare(client, payloads)
    retained = retained_sequences(client)
    latest = stop
    covered = latest - 1
    if latest not in retained or covered not in retained:
        raise RuntimeError("最新帧未保留在留证尾部")
    latest_payload, covered_payload = payloads[latest], payloads[covered]
    cases = {
        "latest_same": (latest_payload,
                        {"verdict": "accepted", "basis": "receipt", "accepted": True,
                         "next_sequence": latest + 1},
                        {"state": "retained", "digest_available": True}),
        "latest_other": (nudge(latest_payload),
                         {"verdict": "conflict", "basis": "receipt_conflict", "accepted": False,
                          "next_sequence": latest + 1},
                         {}),
        "covered_same": (covered_payload,
                         {"verdict": "accepted", "basis": "retained_frame", "accepted": True,
                          "next_sequence": latest + 1},
                         {"state": "retained", "digest_available": True}),
        "covered_other": (nudge(covered_payload),
                          {"verdict": "conflict", "basis": "retained_conflict", "accepted": False,
                           "next_sequence": latest + 1},
                          {"state": "retained"}),
    }
    before = fingerprint(client)
    report = load(client, cases)
    unchanged(before, fingerprint(client), "bundle", load.frame_gain)

    return {"latest": latest, "covered": covered, "retained_sequences": sorted(retained),
            "cases": report, "next_sequence": latest + 1}


def case_rotated(client):
    """Rotate out a previously confirmed old frame, then ask about it again."""
    publish(client, "bundle")
    last = client.get(f"/probes/{PROBE}")["last"]["sequence"]
    target, confirmed = find_retained_older(client, last)
    payload = batch(target, SIZE)
    if confirmed["verdict"] != "accepted" or confirmed["basis"] != "retained_frame":
        raise RuntimeError(f"轮出前的旧批段未能由原始帧确认: {confirmed}")
    for sequence in range(last + 1, last + 10):
        admit(client, PROBE, sequence)
    if any(row["sequence"] == target for row in tail_frames(client)):
        raise RuntimeError("旧帧未被轮出留证尾部")
    evidence = {"state": "rotated", "digest_available": False}
    cases = {
        "rotated_same": (payload,
                         {"verdict": "unknown", "basis": "frame_rotated", "accepted": None,
                          "sequence_accepted": True, "payload_match": None},
                         evidence),
        "rotated_other": (nudge(payload),
                          {"verdict": "unknown", "basis": "frame_rotated", "accepted": None,
                           "sequence_accepted": True, "payload_match": None},
                          evidence),
    }
    before = fingerprint(client)
    report = load(client, cases)
    unchanged(before, fingerprint(client), "rotated", load.frame_gain)
    return {"rotated": target, "confirmed_before_rotation": confirmed["basis"],
            "cases": report, "scope": describe_scope(client, target)}


def case_quiet(client):
    """Quiet mode leaves no raw frame: an old acceptance stays unknowable."""
    publish(client, "quiet")
    start = client.get(f"/probes/{PROBE}")["last"]["sequence"]
    payloads = {}
    for sequence in range(start + 1, start + 5):
        admit(client, PROBE, sequence)
        payloads[sequence] = batch(sequence, SIZE)
    target = start + 1
    payload = payloads[target]
    if retained_sequences(client).get(target):
        raise RuntimeError("quiet 工况不应留下原始帧")
    evidence = {"state": "never_written", "digest_available": False}
    cases = {
        "quiet_same": (payload,
                       {"verdict": "unknown", "basis": "no_raw_frame", "accepted": None,
                        "sequence_accepted": True, "payload_match": None},
                       evidence),
        "quiet_other": (nudge(payload),
                        {"verdict": "unknown", "basis": "no_raw_frame", "accepted": None,
                         "sequence_accepted": True, "payload_match": None},
                        evidence),
    }
    before = fingerprint(client)
    report = load(client, cases)
    unchanged(before, fingerprint(client), "quiet", 0)
    scope = describe_scope(client, target)
    if any(row["probe"] == PROBE and row["sequence"] == target for row in tail_frames(client)):
        raise RuntimeError("quiet 期间出现了原始帧")
    publish(client, "bundle")
    return {"quiet": target, "cases": report, "scope": scope}


def describe_scope(client, target):
    """Ask once and record what an unknowable answer still knows."""
    body, _ = verify(client, batch(target, SIZE), {"verdict": "unknown"}, {})
    evidence = body["evidence"]
    if not evidence["known_sequences"]:
        raise RuntimeError("证据不足时未给出已知序号范围")
    if evidence["retained_frames"] is None and evidence["frames_written"] <= 0:
        raise RuntimeError("证据不足时未给出留证范围")
    if evidence["known_sequences"][0] > target or evidence["known_sequences"][1] < target:
        raise RuntimeError("已知序号范围未覆盖被查询的旧批段")
    return {"verdict": body["verdict"], "basis": body["basis"], "next_sequence": body["next_sequence"],
            "sequence_accepted": body["sequence_accepted"], "payload_match": body["payload_match"],
            "state": evidence["state"], "retained_frames": evidence["retained_frames"],
            "known_sequences": evidence["known_sequences"],
            "frames_written": evidence["frames_written"], "segments": evidence["segments"],
            "writable": evidence["writable"], "samples": evidence["samples"]}


def case_identity(client):
    """The shift operator checks without a restart; /live identity must not move."""
    before = client.get("/live")
    identity = before["process"]
    revision = before["edition"]["revision"]
    frames = client.get("/medium")["frames_written"]
    outcomes = before["outcomes"]
    last = client.get(f"/probes/{PROBE}")["last"]
    verify(client, batch(last["sequence"], SIZE), {"verdict": "accepted", "basis": "receipt"})
    after = client.get("/live")
    if after["process"]["instance"] != identity["instance"] or after["process"]["pid"] != identity["pid"]:
        raise RuntimeError("核验期间实例标识变化")
    if after["edition"]["revision"] != revision or after["outcomes"] != outcomes:
        raise RuntimeError("交接核验改变了策略代次或接纳计数")
    if client.get("/medium")["frames_written"] != frames:
        raise RuntimeError("交接核验写入了新帧")
    return {"instance": identity["instance"], "pid": identity["pid"], "revision": revision,
            "start_ticks": identity.get("linux", {}).get("start_ticks"),
            "frames_written": frames, "outcomes": outcomes}


def align_identity(start, end, label):
    """Rehearsal bookends: /live must show the same instance and start identity."""
    for key in ("instance", "pid"):
        if start["process"][key] != end["process"][key]:
            raise RuntimeError(f"{label}: 演练前后实例 {key} 不一致")
    if start["process"].get("linux", {}).get("start_ticks") != \
            end["process"].get("linux", {}).get("start_ticks"):
        raise RuntimeError(f"{label}: 演练前后 Linux 启动拍不一致")


def handoff(client):
    opening = client.get("/live")
    bundle = case_bundle(client)
    rotated = case_rotated(client)
    quiet = case_quiet(client)
    identity = case_identity(client)
    closing = client.get("/live")
    align_identity(opening, closing, "全流程")
    return {"probe": PROBE, "source": SOURCE, "rounds": ROUNDS, "p95_limit_ms": P95_LIMIT_MS,
            "bundle": bundle, "rotated": rotated, "quiet": quiet, "identity": identity,
            "instance_aligned": True}
