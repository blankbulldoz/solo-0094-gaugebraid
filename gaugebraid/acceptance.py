"""对真实运行中的接收站重复执行接单与封线竞态验收。

演练只通过公开 HTTP 入口：从 `/probes/{probe}` 的当前封线与末次回执、
`/live` 的生效留证档位与进程实例定位起点，让 128 样本批段与恰好封住该
拍窗的封线按两种顺序复演，并在真实请求区间重叠时让两者并发抵达。

先后由服务回执与实际入账分布判定，不采用客户端响应到达次序。每轮同时
由另一路持续提交到独立探针，值班员无需停站；各轮观测都用实例标识对齐。
"""

from bisect import bisect_left
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Thread
from time import monotonic, monotonic_ns, sleep

from .batches import Batch
from .client import Client
from .demo import batch
from .histogram import BUCKETS

WIDTH = 64
SIZE = 128
ROUNDS = 30
BUDGET = 15.0
TAIL = 16
FRAME_KEYS = ("sequence", "samples", "revision", "evidence_frame")


class DrillError(RuntimeError):
    """演练事实与服务承诺不一致。"""


class Deadline(DrillError):
    """预算内无法继续发起真实请求。"""


class Check(DrillError):
    """某项核对未通过。"""


def _check(record, name, condition, detail):
    record["checks"][name] = condition
    if not condition:
        raise Check(f"{name}: {detail}")
    return True


def _distribution(rows):
    result = {"samples": 0, "total_us": 0, "min_us": None, "max_us": None,
              "counts": [0] * (len(BUCKETS) + 1)}
    for row in rows:
        result["counts"][bisect_left(BUCKETS, row["micros"])] += 1
        result["samples"] += 1
        result["total_us"] += row["micros"]
        result["min_us"] = row["micros"] if result["min_us"] is None else min(result["min_us"], row["micros"])
        result["max_us"] = row["micros"] if result["max_us"] is None else max(result["max_us"], row["micros"])
    return result


def _merged(operations, rows):
    merged = {name: {**dist, "counts": list(dist["counts"])} for name, dist in operations.items()}
    for row in rows:
        target = merged.setdefault(row["operation"], _distribution(()))
        target["counts"][bisect_left(BUCKETS, row["micros"])] += 1
        target["samples"] += 1
        target["total_us"] += row["micros"]
        target["min_us"] = row["micros"] if target["min_us"] is None else min(target["min_us"], row["micros"])
        target["max_us"] = row["micros"] if target["max_us"] is None else max(target["max_us"], row["micros"])
    return merged


def _ops(view, start):
    for row in view["windows"]:
        if row["start"] == start:
            return row["operations"]
    return {}


def _window(view, start):
    for row in view["windows"]:
        if row["start"] == start:
            return row
    return None


def _receipt(view):
    return view["last"]


def _same_receipt(left, right):
    if left is None or right is None:
        return left is None and right is None
    return all(left[key] == right[key] for key in FRAME_KEYS)


def _common_rows(left, right):
    """只比较两次读数都仍保留的拍窗行：两次之间被淘汰的旧行不可再核对。"""
    left_rows = {(row["start"], row["end"]): _rows_view(row["operations"])
                 for row in left["windows"]}
    right_rows = {(row["start"], row["end"]): _rows_view(row["operations"])
                  for row in right["windows"]}
    shared = sorted(set(left_rows) & set(right_rows))
    return shared, [left_rows[key] for key in shared], [right_rows[key] for key in shared]


def _same_windows(left, right):
    _, before, after = _common_rows(left, right)
    return before == after


def _rows_view(operations):
    return {name: (dist["samples"], dist["total_us"], dist["min_us"], dist["max_us"],
                   list(dist["counts"]))
            for name, dist in operations.items()}


def _same_retained(before, after):
    """封线推进后只比较两视图都保留的行；越界旧窗被淘汰是承诺行为。"""
    _, left, right = _common_rows(before, after)
    return left == right


def _window_total(view, start):
    return sum(dist["samples"] for dist in _ops(view, start).values())


def _sealed(view, start):
    row = _window(view, start)
    return bool(row and row["sealed"] and row["end"] == start + WIDTH)


def _sealed_if_observed(view, start):
    """空窗保持未观测；有行的窗必须已封住。"""
    row = _window(view, start)
    return row is None or (row["sealed"] and row["end"] == start + WIDTH)


def _brief(call):
    body = call["body"]
    row = {"path": call["path"], "status": call["status"], "ms": call["ms"]}
    if isinstance(body, dict):
        for key in ("sequence", "replayed", "frontier", "error"):
            if key in body:
                row[key] = body[key]
    return row


class Drill:
    def __init__(self, client, *, probe="bench-x", side="bench-y", rounds=ROUNDS,
                 budget=BUDGET, size=SIZE):
        self.client = client
        self.origin = client.origin
        self.probe = probe
        self.side = side
        self.rounds = rounds
        self.size = size
        self.started = monotonic()
        self.budget = budget
        self.deadline = self.started + budget
        timeout = getattr(client, "timeout", 1.5)
        # 收尾还要读取三次服务状态：预算必须先留出这些读数的时间。
        self.reserve = 2 * timeout + 0.3
        self.cutoff = self.deadline - self.reserve
        self.closing = self.deadline - 1.5 * timeout - 0.1
        if self.cutoff <= self.started:
            raise DrillError(
                f"预算 {budget:g} 秒不足以完成起点读数与收尾读数，"
                f"请给出大于 {self.reserve + 0.1:g} 秒的预算")
        self.instance = None
        self.tier = None
        self.evidence = False
        self.last_frame = 0
        self.accepted_batches = 0
        self.accepted_samples = 0
        self.expected_rows = {}
        self.current_record = None
        self.last_accepted_sequence = None
        self.modeled_samples = 0
        self.details = []
        self.failures = []
        self.side_stats = {"accepted": 0, "samples": 0, "errors": [],
                           "start_sequence": None, "start_samples": None}

    # -- HTTP envelope -------------------------------------------------------
    def call(self, path, data=None):
        if monotonic() >= self.cutoff:
            raise Deadline(f"{self.budget:g} 秒预算内无法继续发起请求")
        started = monotonic_ns()
        try:
            status, body, elapsed = self.client.exchange(path, data)
        except (OSError, ValueError) as error:
            raise DrillError(f"{path}: 请求失败 {error}") from None
        return {"path": path, "status": status, "body": body, "ms": round(elapsed, 3),
                "started_ns": started, "finished_ns": monotonic_ns()}

    def expect(self, path, status, data=None):
        call = self.call(path, data)
        if call["status"] != status:
            raise Check(f"{path}: 应返回 {status}，实际 {call['status']}: {call['body']}")
        return call

    def probe_read(self):
        call = self.expect(f"/probes/{self.probe}", 200)
        if call["body"].get("probe") != self.probe:
            raise DrillError("探针回执与请求不一致")
        return call["body"]

    def live_read(self):
        body = self.expect("/live", 200)["body"]
        instance = body["process"]["instance"]
        if self.instance is None:
            self.instance = instance
        elif instance != self.instance:
            raise DrillError("服务实例标识在演练中改变")
        return body

    # -- request helpers -----------------------------------------------------
    def payload(self, sequence, tick, salt):
        rows = batch(sequence, self.size, tick=tick, noise=salt)["samples"]
        payload = {"sequence": sequence, "samples": rows}
        return payload, Batch.decode(payload).digest

    def accept(self, record, sequence, tick, salt, label):
        payload, digest = self.payload(sequence, tick, salt)
        call = self.expect(f"/probes/{self.probe}/batches", 201, payload)
        body = call["body"]
        _check(record, f"{label}_receipt",
               body["sequence"] == sequence and body["digest"] == digest
               and body["samples"] == self.size and body["replayed"] is False,
               "接单回执与提交内容不一致")
        if self.evidence:
            _check(record, f"{label}_frame", isinstance(body["evidence_frame"], int)
                   and body["evidence_frame"] > self.last_frame, "留证帧号未随接单递增")
            self.last_frame = body["evidence_frame"]
        record["requests"].append(_brief(call))
        record["receipts"].append({"label": label, "sequence": sequence, "digest": digest,
                                   "revision": body["revision"],
                                   "evidence_frame": body["evidence_frame"],
                                   "samples": self.size, "payload": payload})
        return body, payload

    def replay(self, record, receipt):
        body = self.expect(f"/probes/{self.probe}/batches", 200, receipt["payload"])["body"]
        _check(record, "replay_receipt",
               body.get("replayed") is True and body["sequence"] == receipt["sequence"]
               and body["digest"] == receipt["digest"] and body["samples"] == self.size,
               "精确重投没有返回原回执")
        record["requests"].append({"path": f"/probes/{self.probe}/batches", "status": 200,
                                   "replayed": True})

    def advance(self, record, value, label):
        call = self.expect(f"/probes/{self.probe}/frontier", 200, {"frontier": value})
        _check(record, f"{label}_receipt", call["body"]["frontier"] == value,
               "封线回执与请求不一致")
        record["requests"].append(_brief(call))
        return call["body"]

    def verify_evidence(self, record):
        if not self.evidence:
            record["evidence"] = {"status": "unavailable_quiet",
                                  "detail": "quiet 档只核对采集与分布，原始留证不可查"}
            return
        call = self.expect(f"/evidence?limit={TAIL}", 200)
        frames = {frame["frame"]: frame for frame in call["body"]["frames"]}
        entries = []
        for receipt in record["receipts"]:
            frame = frames.get(receipt["evidence_frame"])
            entry = {"frame": receipt["evidence_frame"], "retained": frame is not None}
            if frame is not None:
                entry["matched"] = (frame["probe"] == self.probe
                                    and frame["sequence"] == receipt["sequence"]
                                    and frame["digest"] == receipt["digest"]
                                    and frame["revision"] == receipt["revision"]
                                    and frame["samples"] == receipt["payload"]["samples"])
                _check(record, "evidence_frame", entry["matched"],
                       f"帧 {receipt['evidence_frame']} 与回执或原始样本不一致")
            else:
                entry["matched"] = False
            entries.append(entry)
        record["evidence"] = {"status": "verified" if all(e["matched"] for e in entries)
                              else "rolled_out", "frames": entries,
                              "last_frame": call["body"]["last_frame"]}
        _check(record, "evidence_tail", all(e["matched"] for e in entries),
               "回执指向的原始留证不在保留尾读中")

    def verify_unchanged(self, record, before, after, label):
        _check(record, f"{label}_receipt", _same_receipt(_receipt(before), _receipt(after)),
               "拒绝的批段改变了接单回执")
        _check(record, f"{label}_distribution", _same_retained(before, after),
               "拒绝的批段改变了拍窗分布")

    def verify_accounting(self, record, before, after, tick, payload, label):
        _check(record, f"{label}_distribution",
               _ops(after, tick) == _merged(_ops(before, tick), payload["samples"]),
               "接单后的分布与提交样本不一致")
        _check(record, f"{label}_total",
               _window_total(after, tick) == _window_total(before, tick) + self.size,
               "拍窗样本总量未按接单增加")

    def fold(self, samples):
        for row in samples:
            start = row["tick"] // WIDTH * WIDTH
            rows = self.expected_rows.setdefault(start, {})
            target = rows.setdefault(row["operation"], _distribution(()))
            target["counts"][bisect_left(BUCKETS, row["micros"])] += 1
            target["samples"] += 1
            target["total_us"] += row["micros"]
            target["min_us"] = (row["micros"] if target["min_us"] is None
                                else min(target["min_us"], row["micros"]))
            target["max_us"] = (row["micros"] if target["max_us"] is None
                                else max(target["max_us"], row["micros"]))
            self.modeled_samples += 1

    def verify_distribution(self, final_view):
        """按回执与留证（而非客户端响应次序）重建分布，与最终保留范围逐行核对。"""
        floor = final_view["earliest_retained"]
        retained = {start: rows for start, rows in self.expected_rows.items()
                    if start >= floor and start < final_view["frontier"]}
        actual = {row["start"]: row["operations"] for row in final_view["windows"]}
        matches = []
        for start in sorted(set(retained) | set(actual)):
            expected = retained.get(start)
            observed = actual.get(start)
            matches.append({"start": start, "in_distribution": observed is not None,
                            "from_receipts": expected is not None,
                            "equal": expected is not None and observed is not None
                            and _rows_view(expected) == _rows_view(observed)})
        return matches

    def finish(self, record, final_view, kind, accepted, classification):
        self.accepted_batches += accepted
        self.accepted_samples += accepted * self.size
        # 把本轮每一笔真实接纳折进全演练模型，供最终按分布重建核对。
        for receipt in record["receipts"]:
            self.fold(receipt["payload"]["samples"])
            self.last_accepted_sequence = receipt["sequence"]
        self.verify_evidence(record)
        record["kind"] = kind
        record["classification"] = classification
        record["accepted"] = accepted
        record["final"] = {"frontier": final_view["frontier"],
                           "last_sequence": (final_view["last"] or {}).get("sequence"),
                           "next_sequence": (final_view["last"]["sequence"] + 1
                                             if final_view["last"] else 1),
                           "windows": [{"start": row["start"], "end": row["end"],
                                        "sealed": row["sealed"],
                                        "samples": sum(dist["samples"]
                                                       for dist in row["operations"].values())}
                                       for row in final_view["windows"]]}
        self.details.append(record)
        return record

    def new_round(self, number, kind):
        record = {"round": number, "kind": kind, "checks": {}, "requests": [],
                  "receipts": [], "in_flight": [], "overlap": None, "order": None}
        self.current_record = record
        return record

    # -- two serialized orders ----------------------------------------------
    def round_intake(self, number):
        """批段先到、封线后到：已接纳批段应留在封窗分布里。"""
        record = self.new_round(number, "intake_before_frontier")
        view = self.probe_read()
        live = self.live_read()
        _check(record, "start_identity", live["process"]["instance"] == self.instance,
               "起点观测与实例标识不一致")
        frontier = view["frontier"]
        sequence = view["last"]["sequence"] + 1 if view["last"] else 1
        record["start"] = {"frontier": frontier, "sequence": sequence}
        receipt, payload = self.accept(record, sequence, frontier, number, "sealed_batch")
        mid = self.probe_read()
        _check(record, "frontier_held", mid["frontier"] == frontier,
               "接单不应自行推进封线")
        self.verify_accounting(record, view, mid, frontier, payload, "before_frontier")
        sealed = self.advance(record, frontier + WIDTH, "seal")
        _check(record, "sealed_exactly", sealed["frontier"] == frontier + WIDTH
               and _sealed(sealed, frontier), "封线没有恰好封住样本拍窗")
        sealed_view = self.probe_read()
        _check(record, "sealed_receipt", _same_receipt(receipt, sealed_view["last"]),
               "封线推进改变了已接纳的回执")
        _check(record, "sealed_distribution", _ops(sealed_view, frontier)
               == _merged(_ops(view, frontier), payload["samples"]),
               "封窗后的分布与起点分布加提交样本不一致")
        _check(record, "sealed_total",
               _window_total(sealed_view, frontier) == _window_total(view, frontier) + self.size,
               "封窗的样本总量未按起点的量增加")
        repeat = self.advance(record, frontier + WIDTH, "equal_frontier")
        _check(record, "equal_frontier", repeat["frontier"] == frontier + WIDTH
               and _same_windows(repeat, sealed_view), "封线恰好相等时视图发生变化")
        stale_payload, _ = self.payload(sequence + 1, frontier, number + 100)
        stale = self.call(f"/probes/{self.probe}/batches", stale_payload)
        record["requests"].append(_brief(stale))
        _check(record, "sealed_before_rejected", stale["status"] == 409
               and stale["body"].get("error") == "sealed_window",
               "封线之前的批段未被拒绝")
        stale_view = self.probe_read()
        self.verify_unchanged(record, sealed_view, stale_view, "sealed_reject")
        _check(record, "rejected_kept_sequence", stale_view["last"]["sequence"] == sequence,
               "被拒绝的批段推进了接单序号")
        following, following_payload = self.accept(record, sequence + 1, frontier + WIDTH,
                                                   number + 200, "next_window")
        _check(record, "next_tick_equals_frontier",
               min(row["tick"] for row in following_payload["samples"]) == frontier + WIDTH,
               "下一批段首个拍号未恰好落在封线上")
        next_view = self.probe_read()
        self.verify_accounting(record, sealed_view, next_view, frontier + WIDTH,
                               following_payload, "next_window")
        self.replay(record, record["receipts"][-1])
        replay_view = self.probe_read()
        _check(record, "replay_no_accounting", _same_windows(replay_view, next_view),
               "精确重投再次计入了分布")
        _check(record, "replay_kept_receipt", _same_receipt(_receipt(next_view),
                                                            _receipt(replay_view)),
               "精确重投改变了接单回执")
        # 恰好封住「刚接纳、随后封窗」的那一拍窗时，其样本必须仍在分布里。
        next_start = frontier + WIDTH
        final = self.advance(record, next_start + WIDTH, "seal_next")
        _check(record, "next_sealed_exactly", final["frontier"] == next_start + WIDTH
               and _sealed(final, next_start), "下一拍窗未被恰好封住")
        final_view = self.probe_read()
        _check(record, "next_sealed_total",
               _window_total(final_view, next_start) == _window_total(next_view, next_start),
               "下一拍窗封住后样本总量发生变化")
        _check(record, "next_sequence", final_view["last"]["sequence"] == sequence + 1,
               "下一笔合法接单序号与回执不符")
        return self.finish(record, final_view, record["kind"], 2, {})

    def round_frontier(self, number):
        """封线先到、批段后到：跨线批段整批拒绝且不改变分布。"""
        record = self.new_round(number, "frontier_before_intake")
        view = self.probe_read()
        live = self.live_read()
        _check(record, "start_identity", live["process"]["instance"] == self.instance,
               "起点观测与实例标识不一致")
        frontier = view["frontier"]
        sequence = view["last"]["sequence"] + 1 if view["last"] else 1
        record["start"] = {"frontier": frontier, "sequence": sequence}
        sealed = self.advance(record, frontier + WIDTH, "seal")
        _check(record, "previous_window", _sealed_if_observed(sealed, frontier),
               "封线推进没有完成已观测的旧拍窗")
        _check(record, "frontier_only", _same_retained(view, sealed)
               and sealed["frontier"] == frontier + WIDTH, "推进封线改变了保留范围内的分布")
        sealed_view = self.probe_read()
        _check(record, "seal_kept_receipt", _same_receipt(_receipt(view),
                                                          _receipt(sealed_view)),
               "推进封线改变了末次回执")
        stale_payload, _ = self.payload(sequence, frontier, number)
        stale = self.call(f"/probes/{self.probe}/batches", stale_payload)
        record["requests"].append(_brief(stale))
        _check(record, "late_batch_rejected", stale["status"] == 409
               and stale["body"].get("error") == "sealed_window",
               "推进后才到的旧拍段未被拒绝")
        late_view = self.probe_read()
        self.verify_unchanged(record, sealed_view, late_view, "late_reject")
        _check(record, "late_kept_sequence", late_view["last"]["sequence"] + 1 == sequence,
               "被拒绝的旧批段没有保留下一合法序号")
        accepted, payload = self.accept(record, sequence, frontier + WIDTH,
                                        number + 300, "recovered")
        after = self.probe_read()
        self.verify_accounting(record, sealed_view, after, frontier + WIDTH,
                               payload, "recovered")
        self.replay(record, record["receipts"][-1])
        replay_view = self.probe_read()
        _check(record, "replay_no_accounting", _same_windows(replay_view, after),
               "精确重投再次计入了分布")
        final = self.advance(record, frontier + 2 * WIDTH, "seal_next")
        _check(record, "next_sealed_exactly", final["frontier"] == frontier + 2 * WIDTH
               and _sealed(final, frontier + WIDTH), "恢复拍窗未被恰好封住")
        final_view = self.probe_read()
        _check(record, "next_sealed_total",
               _window_total(final_view, frontier + WIDTH)
               == _window_total(after, frontier + WIDTH),
               "恢复拍窗封住后样本总量发生变化")
        equal = self.advance(record, final["frontier"], "equal_frontier")
        _check(record, "equal_frontier",
               equal["frontier"] == final["frontier"] and _same_windows(equal, final_view),
               "封线恰好相等时窗口视图发生变化")
        _check(record, "next_sequence", final_view["last"]["sequence"] == sequence,
               "下一笔合法接单序号与回执不符")
        return self.finish(record, final_view, record["kind"], 1, {})

    # -- genuinely overlapping requests -------------------------------------
    def round_concurrent(self, number):
        """两笔真实请求区间重叠；先后只看服务回执与实际入账。"""
        record = self.new_round(number, "concurrent")
        view = self.probe_read()
        live = self.live_read()
        _check(record, "start_identity", live["process"]["instance"] == self.instance,
               "起点观测与实例标识不一致")
        frontier = view["frontier"]
        sequence = view["last"]["sequence"] + 1 if view["last"] else 1
        payload, digest = self.payload(sequence, frontier, number)
        record["start"] = {"frontier": frontier, "sequence": sequence}
        ready = Barrier(2)
        lane = {}

        def send_frontier():
            ready.wait(timeout=1.5)
            return self.call(f"/probes/{self.probe}/frontier",
                             {"frontier": frontier + WIDTH})

        def send_batch():
            ready.wait(timeout=1.5)
            # 在发送前拍一份即时起点：两笔请求的入账都相对它比较。
            lane["sent_ns"] = monotonic_ns()
            lane["view"] = self.probe_read()
            return self.call(f"/probes/{self.probe}/batches", payload)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(send_frontier)
            second = pool.submit(send_batch)
            # 重叠窗口很短：只在两笔请求确实都还在途时采样服务端活动票据。
            while not (first.done() or second.done()):
                if monotonic() >= self.cutoff:
                    break
                self.observe_active(record, budget=0.0004)
            frontier_call = first.result(timeout=1.5)
            batch_call = second.result(timeout=1.5)
        instant = lane.get("view", view)
        record["requests"].extend([_brief(frontier_call), _brief(batch_call)])
        overlap = (frontier_call["started_ns"] < batch_call["finished_ns"]
                   and batch_call["started_ns"] < frontier_call["finished_ns"])
        record["overlap"] = overlap
        _check(record, "concurrent_sealed_receipt",
               frontier_call["status"] == 200
               and frontier_call["body"]["frontier"] == frontier + WIDTH,
               "并发封线回执异常")
        after = self.probe_read()
        _check(record, "concurrent_frontier", after["frontier"] == frontier + WIDTH,
               "并发后封线没有推进到请求值")
        status = batch_call["status"]
        if status == 201:
            order = "batch_before_frontier"
            accepted_body = batch_call["body"]
            receipt_ok = (after["last"] is not None and after["last"]["sequence"] == sequence
                          and after["last"]["digest"] == digest)
            accounting_ok = (_ops(after, frontier) == _merged(_ops(instant, frontier),
                                                              payload["samples"])
                             and _window_total(after, frontier)
                             == _window_total(instant, frontier) + self.size)
            kept_ok = _same_retained(instant, after)
            if receipt_ok and self.evidence:
                _check(record, "concurrent_frame",
                       isinstance(accepted_body["evidence_frame"], int)
                       and accepted_body["evidence_frame"] > self.last_frame,
                       "留证帧号未随接单递增")
                self.last_frame = accepted_body["evidence_frame"]
            record["receipts"].append({"label": "concurrent", "sequence": sequence,
                                       "digest": digest, "revision": accepted_body["revision"],
                                       "evidence_frame": accepted_body["evidence_frame"],
                                       "samples": self.size, "payload": payload})
            fixed_view = after
            equal_value = frontier + WIDTH
            accepted = 1
            classification = {order: 1}
        elif status == 409 and batch_call["body"].get("error") == "sealed_window":
            order = "frontier_before_batch"
            receipt_ok = _same_receipt(_receipt(instant), _receipt(after))
            accounting_ok = _same_retained(instant, after)
            recovered, recovered_payload = self.accept(record, sequence, frontier + WIDTH,
                                                       number + 400, "recovered")
            recovered_view = self.probe_read()
            self.verify_accounting(record, after, recovered_view, frontier + WIDTH,
                                   recovered_payload, "recovered")
            self.replay(record, record["receipts"][-1])
            replay_view = self.probe_read()
            _check(record, "replay_no_accounting", _same_windows(replay_view, recovered_view),
                   "精确重投再次计入了分布")
            final = self.advance(record, frontier + 2 * WIDTH, "seal_recovered")
            _check(record, "recovered_sealed_exactly",
                   final["frontier"] == frontier + 2 * WIDTH and _sealed(final, frontier + WIDTH),
                   "恢复拍窗未被恰好封住")
            fixed_view = self.probe_read()
            _check(record, "recovered_total",
                   _window_total(fixed_view, frontier + WIDTH)
                   == _window_total(recovered_view, frontier + WIDTH),
                   "恢复拍窗封住后样本总量发生变化")
            equal_value = final["frontier"]
            accepted = 1
            classification = {order: 1}
            kept_ok = True
        else:
            order = "inconsistent"
            receipt_ok = accounting_ok = kept_ok = False
            accepted = 0
            classification = {"inconsistent": 1}
            fixed_view = after
        record["order"] = {"result": order, "from_receipt": bool(receipt_ok),
                           "from_accounting": bool(accounting_ok),
                           "batch_status": status, "client_response_order_used": False}
        _check(record, "concurrent_order",
               order != "inconsistent" and receipt_ok and accounting_ok,
               "并发两笔请求的实际入账与服务回执互相矛盾")
        _check(record, "concurrent_kept", kept_ok or order == "frontier_before_batch",
               "已接纳早前拍窗的分布被并发接单改写")
        sample_start = frontier if order == "batch_before_frontier" else frontier + WIDTH
        _check(record, "concurrent_sealed_exactly",
               _sealed(fixed_view, sample_start)
               and _window_total(fixed_view, sample_start)
               == _window_total(instant, sample_start) + self.size,
               "并发封线没有恰好封住样本拍窗")
        equal = self.advance(record, equal_value, "equal_frontier")
        _check(record, "equal_frontier",
               equal["frontier"] == equal_value and _same_windows(equal, fixed_view),
               "封线恰好相等时窗口视图发生变化")
        _check(record, "next_sequence",
               fixed_view["last"]["sequence"] == sequence
               and fixed_view["last"]["replayed"] is False,
               "并发后的下一笔合法接单序号与回执不符")
        return self.finish(record, fixed_view, record["kind"], accepted, classification)

    # -- side source ---------------------------------------------------------
    def side_stream(self, stop):
        client = Client(self.origin, timeout=getattr(self.client, "timeout", 1.5))
        stats = self.side_stats
        try:
            state = client.get(f"/probes/{self.side}")
            sequence = state["last"]["sequence"] + 1 if state["last"] else 1
            tick = state["frontier"]
            stats["start_sequence"] = sequence - 1
            stats["start_samples"] = sum(dist["samples"] for row in state["windows"]
                                         for dist in row["operations"].values())
            salt = 0
            while not stop.is_set() and monotonic() < self.cutoff:
                payload = {"sequence": sequence, "samples": [
                    {"tick": tick, "operation": "read", "micros": 40 + salt % 997}]}
                try:
                    status, body, _ = client.exchange(f"/probes/{self.side}/batches", payload)
                except (OSError, ValueError) as error:
                    stats["errors"].append(f"side request: {error}")
                    return
                if status == 201:
                    if body.get("sequence") != sequence:
                        stats["errors"].append("side receipt mismatch")
                        return
                    stats["accepted"] += 1
                    stats["samples"] += 1
                    sequence += 1
                    salt += 1
                elif status == 429:
                    sleep(0.004)
                    continue
                else:
                    stats["errors"].append(f"side status {status}: {body}")
                    return
                sleep(0.025)
        except RuntimeError as error:
            stats["errors"].append(str(error))

    def observe_active(self, record, budget=0.08):
        """在真实请求仍在途时读取服务端活动票据，直到观察到或预算耗尽。"""
        until = monotonic() + budget
        while monotonic() < until:
            try:
                status, body, _ = self.client.exchange("/live")
            except (OSError, ValueError):
                return False
            if status == 200:
                for ticket in body.get("active", []):
                    if ticket.get("probe") == self.probe:
                        entry = {key: ticket[key]
                                 for key in ("probe", "sequence", "revision", "age_us")}
                        if entry not in record["in_flight"]:
                            record["in_flight"].append(entry)
                            return True
            sleep(0.001)
        return False

    def verify_side(self, initial, state):
        if state is None:
            return {"ok": False, "errors": ["closing read unavailable"], "instance": self.instance}
        stats = self.side_stats
        samples = sum(dist["samples"] for row in state["windows"]
                      for dist in row["operations"].values())
        expected_sequence = stats["start_sequence"] + stats["accepted"]
        # 演练期间另一路持续推进：回执与分布必须同时前进到同一点。
        ok = (not stats["errors"] and stats["accepted"] > 0
              and state["last"] is not None
              and state["last"]["sequence"] == expected_sequence
              and samples == stats["start_samples"] + stats["samples"])
        return {"ok": ok, "accepted_batches": stats["accepted"],
                "accepted_samples": stats["samples"],
                "start_sequence": stats["start_sequence"],
                "last_sequence": (state["last"] or {}).get("sequence"),
                "distribution_delta": samples - stats["start_samples"],
                "advanced": (state["last"] is not None
                             and (initial["last_sequence"] is None
                                  or state["last"]["sequence"] > initial["last_sequence"])),
                "errors": stats["errors"], "instance": self.instance, "start": initial}

    def probe_read_side(self):
        call = self.call(f"/probes/{self.side}")
        if call["status"] != 200:
            raise Check(f"/probes/{self.side}: 应返回 200，实际 {call['status']}")
        return call["body"]

    def closing_read(self, path):
        """收尾读数使用独立预算：轮次已停止，仍需给出明确结论。"""
        if monotonic() >= self.closing:
            raise Check(f"{path}: 预算不足以读取收尾状态")
        try:
            status, body, _ = self.client.exchange(path)
        except (OSError, ValueError) as error:
            raise Check(f"{path}: 收尾读取失败 {error}") from None
        if status != 200:
            raise Check(f"{path}: 应返回 200，实际 {status}")
        return body

    # -- drive ---------------------------------------------------------------
    def run(self):
        started = self.started
        try:
            return self._run(started)
        except Deadline as error:
            return self.budget_result(started, str(error))
        except DrillError as error:
            raise

    def budget_result(self, started, reason):
        """预算在起点读数阶段就用尽：仍给出可判定的结论，而不是抛出。"""
        return {
            "status": "budget_exhausted",
            "conclusion": f"预算内无法完成起点读数：{reason}",
            "origin": self.origin,
            "start": {"probe": self.probe, "side": self.side,
                      "instance": self.instance},
            "checks": {"rounds": {"planned": self.rounds, "completed": 0, "kinds": {}},
                       "receipts": False, "distribution": False,
                       "evidence": "unavailable_quiet" if not self.evidence else "incomplete",
                       "concurrency": {"covered": False, "overlapped_rounds": 0,
                                       "concurrent_rounds": 0, "active_tickets_seen": 0,
                                       "conclusion": "预算不足，未执行并发轮"}},
            "totals": {"accepted_batches": 0, "accepted_samples": 0,
                       "next_sequence": None, "last": None},
            "rebuild": {"windows": [], "matched": False, "window_count": 0},
            "failures": [{"round": None, "kind": "budget", "error": reason}],
            "rounds": [],
            "elapsed_ms": round(1000 * (monotonic() - started), 3),
            "budget_s": round(self.budget, 3),
        }

    def _run(self, started):
        live = self.live_read()
        profile = live["edition"]["profile"]
        self.tier = profile["mode"]
        self.evidence = self.tier != "quiet"
        probe_view = self.probe_read()
        side_view = self.probe_read_side()
        initial = {"probe": self.probe, "side": self.side, "tier": self.tier,
                   "instance": self.instance,
                   "frontier": probe_view["frontier"],
                   "next_sequence": (probe_view["last"]["sequence"] + 1
                                     if probe_view["last"] else 1),
                   "last_sequence": (probe_view["last"] or {}).get("sequence"),
                   "side_frontier": side_view["frontier"],
                   "side_last_sequence": (side_view["last"] or {}).get("sequence")}
        plan = (self.round_intake, self.round_frontier, self.round_concurrent)
        records = []
        stop = Event()
        side_thread = Thread(target=self.side_stream, args=(stop,), daemon=True)
        stop_reason = None
        kind = None
        side_thread.start()
        try:
            side_thread.join(timeout=0.02)
            if self.size > profile["max_samples"]:
                stop_reason = (f"当前单批上限 {profile['max_samples']} "
                               f"小于验收样本 {self.size}")
                kind = "precheck"
                self.failures.append({"round": None, "kind": "precheck",
                                      "error": stop_reason})
            for number in range(1, self.rounds + 1):
                if stop_reason:
                    break
                if monotonic() >= self.cutoff:
                    raise Deadline(f"{self.budget:g} 秒预算内无法完成全部轮次")
                try:
                    record = plan[(number - 1) % len(plan)](number)
                except Check as error:
                    kind = "mismatch"
                    stop_reason = str(error)
                    self.failures.append({"round": number, "kind": "mismatch",
                                          "error": str(error),
                                          "partial": self.current_record})
                    break
                except Deadline as error:
                    kind = "budget"
                    stop_reason = str(error)
                    self.failures.append({"round": number, "kind": "budget",
                                          "error": str(error)})
                    break
                except DrillError as error:
                    kind = "mismatch"
                    stop_reason = str(error)
                    self.failures.append({"round": number, "kind": "mismatch",
                                          "error": str(error)})
                    break
                records.append(record)
        finally:
            stop.set()
            side_thread.join(timeout=getattr(self.client, "timeout", 1.5) + 0.2)
        try:
            final_probe = self.closing_read(f"/probes/{self.probe}")
            final_live = self.closing_read("/live")
            medium = self.closing_read("/medium")
            side_state = self.closing_read(f"/probes/{self.side}")
        except Check as error:
            self.failures.append({"round": None, "kind": "closing",
                                  "error": str(error)})
            stop_reason = stop_reason or str(error)
            final_probe = {"frontier": 0, "earliest_retained": 0, "windows": [], "last": None}
            final_live = {"process": {"instance": None}}
            medium = {"body": {"writable": False}}
            side_state = None
        fold_matches = self.verify_distribution(final_probe)
        rebuilt = [row for row in fold_matches if row["from_receipts"] or row["in_distribution"]]
        distribution_ok = bool(rebuilt) and all(row["equal"] for row in rebuilt)
        next_sequence_ok = (self.last_accepted_sequence is not None
                            and final_probe["last"] is not None
                            and final_probe["last"]["sequence"] == self.last_accepted_sequence
                            and final_probe["last"]["replayed"] is False)
        side_check = self.verify_side({"frontier": initial["side_frontier"],
                                       "last_sequence": initial["side_last_sequence"]},
                                      side_state)
        if not side_check["advanced"]:
            side_check["ok"] = False
        concurrent = [record for record in records if record["kind"] == "concurrent"]
        overlapped = [record for record in concurrent if record["overlap"]]
        observed_active = [record for record in concurrent if record["in_flight"]]
        if not overlapped:
            concurrency_conclusion = ("并发请求区间未重叠：没有以真实到达先后作判定，"
                                      "两种顺序结论仅来自有序复演")
        elif observed_active:
            concurrency_conclusion = ("并发请求区间真实重叠，先后只按服务回执与实际入账判定："
                                      + "，".join(f"{name} {count} 轮"
                                                 for name, count in Counter(
                                                     record["order"]["result"]
                                                     for record in overlapped).items())
                                      + f"；其中 {len(observed_active)} 轮在请求在途时读到服务端活动票据")
        else:
            concurrency_conclusion = ("并发请求区间真实重叠，先后只按服务回执与实际入账判定："
                                      + "，".join(f"{name} {count} 轮"
                                                 for name, count in Counter(
                                                     record["order"]["result"]
                                                     for record in overlapped).items())
                                      + "；请求窗口过短，服务端活动票据未在采样间隔内被读到（不影响判定依据）")
        verified_evidence = [record for record in records
                             if (record.get("evidence") or {}).get("status") == "verified"]
        evidence_status = ("unavailable_quiet" if not self.evidence
                           else "verified" if len(verified_evidence) == len(records)
                           else "incomplete")
        complete = len(records) == self.rounds and not self.failures
        identity_ok = final_live["process"]["instance"] == self.instance
        if not self.evidence:
            evidence_note = "；留证档位 quiet：只核对采集成功与分布，原始留证不可查（已明确区分）"
        elif evidence_status == "verified":
            evidence_note = "；回执所指原始留证逐帧可按帧号核对"
        else:
            evidence_note = "；原始留证核对未覆盖全部轮次"
        next_sequence = (final_probe["last"]["sequence"] + 1
                         if final_probe["last"] else 1)
        retained_windows = sum(1 for row in fold_matches if row["equal"])
        sample_state = (f"接单 {self.accepted_batches} 笔、{self.accepted_samples} 个样本")
        if fold_matches:
            sample_state += (f"，保留范围内 {retained_windows} 个拍窗可按回执与留证逐桶重建"
                             f"（更早拍窗已按保留边界淘汰，不再可核对）")
        else:
            sample_state += "，本轮没有留下可比对的保留拍窗"
        if stop_reason:
            status = ("budget_exhausted" if kind == "budget"
                      else "precheck_failed" if kind == "precheck" else "fail")
        elif (not complete or not side_check["ok"] or not identity_ok
              or not distribution_ok or not next_sequence_ok):
            status = "fail"
        elif not self.evidence:
            status = "pass_without_evidence"
        else:
            status = "pass"
        conclusion = (f"{len(records)}/{self.rounds} 轮完成，{sample_state}；"
                      f"下一合法序号 {next_sequence}；{concurrency_conclusion}"
                      f"{evidence_note}")
        result = {
            "status": status,
            "conclusion": conclusion,
            "origin": self.origin,
            "start": initial,
            "checks": {
                "rounds": {"planned": self.rounds, "completed": len(records),
                           "kinds": dict(Counter(record["kind"] for record in records))},
                "receipts": complete and not self.failures and next_sequence_ok,
                "distribution": complete and not self.failures and distribution_ok,
                "rebuilt_rows": sum(1 for row in rebuilt if row["equal"]),
                "evidence": evidence_status,
                "side_stream": side_check,
                "identity": {"instance": self.instance, "unchanged": identity_ok},
                "concurrency": {"covered": bool(overlapped),
                                "overlapped_rounds": len(overlapped),
                                "concurrent_rounds": len(concurrent),
                                "active_tickets_seen": len(observed_active),
                                "classifications": dict(Counter(
                                    record["order"]["result"] for record in records
                                    if record.get("order") and record["order"]["result"]
                                    != "inconsistent")),
                                "conclusion": concurrency_conclusion},
            },
            "totals": {"accepted_batches": self.accepted_batches,
                       "accepted_samples": self.accepted_samples,
                       "retention_floor": final_probe["earliest_retained"],
                       "next_sequence": next_sequence,
                       "last": final_probe["last"]},
            "rebuild": {"windows": fold_matches,
                        "matched": distribution_ok,
                        "window_count": len(fold_matches),
                        "from_receipts": "按已接纳回执与留证重建，不依赖响应次序"},
            "final": {"frontier": final_probe["frontier"],
                      "earliest_retained": final_probe["earliest_retained"],
                      "windows": final_probe["windows"]},
            "medium": medium,
            "rounds": self.details,
            "failures": self.failures,
            "elapsed_ms": round(1000 * (monotonic() - started), 3),
            "budget_s": round(self.deadline - started, 3),
        }
        return result


def run_acceptance(client, *, probe="bench-x", side="bench-y", rounds=ROUNDS,
                   budget=BUDGET, size=SIZE):
    """对已在运行的服务执行一次可重复验收。"""
    return Drill(client, probe=probe, side=side, rounds=rounds, budget=budget,
                 size=size).run()
