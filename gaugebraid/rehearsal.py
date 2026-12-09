"""双探针拍窗一次性核对演练。

按题目要求从真实 HTTP 入口驱动：
- rill-a 与 rill-b 各在 64 拍投递 64 个样本；
- 两路封线分开推进，最终让一路的整段 64 拍窗被淘汰；
- 以覆盖 8 个拍窗的区间连续核对 30 次，统计查询 p95；
- 演练期间同进程的独立探针持续接单，两路封线继续推进，已接纳样本数可复核。
"""

from concurrent.futures import ThreadPoolExecutor
from math import ceil
from threading import Event
from time import sleep

from .demo import batch
from .windows import WIDTH

PROBES = ("rill-a", "rill-b")
TICKS = 64
SAMPLES = 64
SPAN = 8
QUERIES = 30
P95_BUDGET_MS = 80.0


def _samples_sixty_four(noise):
    operations = ("read", "write", "flush")
    return [{"tick": tick, "operation": operations[(tick + noise) % 3],
             "micros": 40 + (tick * 97 + noise * 211) % 4096} for tick in range(TICKS)]


def _post(client, probe, sequence, samples):
    status, body, _ = client.exchange(f"/probes/{probe}/batches",
                                      {"sequence": sequence, "samples": samples})
    if status not in (200, 201):
        raise RuntimeError(f"{probe} 批段 {sequence} 被拒绝: {status} {body}")
    return status, body


def _frontier(client, probe, value):
    status, body, _ = client.exchange(f"/probes/{probe}/frontier", {"frontier": value})
    if status != 200:
        raise RuntimeError(f"{probe} 封线推进到 {value} 失败: {status} {body}")
    return body


def _reconcile(client, start, span=SPAN):
    status, body, elapsed = client.exchange(
        f"/reconcile?left={PROBES[0]}&right={PROBES[1]}&start={start}&span={span}")
    if status != 200:
        raise RuntimeError(f"核对请求失败: {status} {body}")
    return body, elapsed


def _background_traffic(client, stop, accepted):
    """独立探针持续接单，演练期间不与两路封线争用同一探针。"""
    last = client.get("/probes/rill-c")["last"]
    next_seq = last["sequence"] + 1 if last else 1
    while not stop.is_set():
        status, body, _ = client.exchange("/probes/rill-c/batches", batch(next_seq, 64))
        if status == 201:
            accepted.append(body["samples"])
            next_seq += 1
        elif status == 429:
            sleep(0.002)
        else:
            raise RuntimeError(f"背景接单异常: {status} {body}")


def _check_same_service_point(report):
    served = report["served_ns"]
    marks = [report["coverage"][probe]["served_ns"] for probe in report["probes"]]
    if marks != [served, served]:
        raise RuntimeError("两路覆盖边界不属于同一个服务时点")
    return served


def _classify(report):
    kinds = {}
    for row in report["windows"]:
        kinds.setdefault(row["combined"], []).append(row["start"])
    return kinds


def _verify_window_states(report):
    for row in report["windows"]:
        sides = row["sides"]
        if len(sides) != 2:
            raise RuntimeError("核对结果未按两路并排呈现")
        for side in sides:
            if side["state"] == "evicted" and side["operations"] is not None:
                raise RuntimeError("已淘汰拍窗仍携带分布，无法与空窗区分")
            if side["state"] == "sealed" and not side["observed"] and side["operations"] != {}:
                raise RuntimeError("已封空窗应显式给出空操作分布")
        if row["combined"] == "sealed_empty" and any(side["observed"] for side in sides):
            raise RuntimeError("空窗判定与观测分布矛盾")
        if row["comparable"] != (row["combined"] == "sealed"):
            raise RuntimeError("可核对标记与合并状态不一致")


def rehearsal(client):
    # 1) 两路各送 64 拍、64 个样本（每拍一个，仅覆盖拍窗 [0,64)）。
    plan = {}
    for ordinal, probe in enumerate(PROBES):
        status, receipt = _post(client, probe, 1, _samples_sixty_four(ordinal))
        plan[probe] = receipt
        if status != 201 or receipt["samples"] != SAMPLES:
            raise RuntimeError(f"{probe} 首批接纳结果异常")
    for probe in PROBES:
        if client.get(f"/probes/{probe}")["accepted_samples"] != SAMPLES:
            raise RuntimeError(f"{probe} 已接纳样本数无法复核")

    # 2) 两路封线分开推进：先各自封住 [0,64)，确认该窗两路分布可并排核对。
    _frontier(client, PROBES[0], WIDTH)
    _frontier(client, PROBES[1], WIDTH)
    sealed_report, _ = _reconcile(client, 0)
    _check_same_service_point(sealed_report)
    first = sealed_report["windows"][0]
    if first["combined"] != "sealed" or not first["comparable"]:
        raise RuntimeError("封住后的首窗应可核对")
    if not all(side["observed"] and side["operations"] for side in first["sides"]):
        raise RuntimeError("两路 [0,64) 拍窗的操作分布未同时呈现")

    # 3) rill-b 一路推到封线 9*64（保留起点 64，[0,64) 被淘汰）；
    #    rill-a 只推到 4*64，二者之间出现已封空窗，封线之后仍是打开窗。
    stop = Event()
    background_accepted = []
    with ThreadPoolExecutor(max_workers=1) as pool:
        worker = pool.submit(_background_traffic, client, stop, background_accepted)
        try:
            _frontier(client, PROBES[1], WIDTH * 9)
            _frontier(client, PROBES[0], WIDTH * 4)

            # 区间 [0, 8*64)：窗 0 在 rill-b 已淘汰；窗 1..3 已封且无样本（空窗）；
            # 窗 4..7 至少一路仍打开。三类状态同区间可见。
            timings = []
            seen = {"evicted": False, "open": False, "sealed_empty": False}
            report = None
            for index in range(QUERIES):
                report, elapsed = _reconcile(client, 0)
                _check_same_service_point(report)
                _verify_window_states(report)
                timings.append(elapsed)
                kinds = _classify(report)
                for key in seen:
                    seen[key] |= bool(kinds.get(key))
                # 演练期间两路封线继续分开推进：rill-b 每次多封两窗保持领先，
                # rill-a 只多封一窗；上限保证最终区间仍同时含淘汰、空窗与打开窗。
                if index % 6 == 5:
                    step = index // 6 + 1
                    _frontier(client, PROBES[1], WIDTH * min(9 + 2 * step, 12))
                    _frontier(client, PROBES[0], WIDTH * min(4 + step, 5))

            first_row = report["windows"][0]
            if first_row["combined"] != "evicted" or first_row["sides"][1]["state"] != "evicted":
                raise RuntimeError("rill-b 的 64 拍窗未按预期被淘汰")
            if first_row["sides"][0]["state"] != "sealed":
                raise RuntimeError("rill-a 同窗应仍在保留范围内可核对")
            final_kinds = _classify(report)
            if not all(final_kinds.get(key) for key in seen):
                raise RuntimeError(f"最终核对区间未同时包含三类拍窗: {final_kinds}")
        finally:
            stop.set()
            worker.result(timeout=10)

    timings.sort()
    p95 = timings[ceil(len(timings) * .95) - 1]
    if p95 > P95_BUDGET_MS:
        raise RuntimeError(f"核对 p95 {p95:.2f}ms 超过 {P95_BUDGET_MS}ms")
    if not all(seen.values()):
        raise RuntimeError(f"演练未同时出现三类拍窗: {seen}")

    # 4) 接纳复核：两路样本数保持 64；同内容重投复用回执且不重复计数；
    #    同进程独立探针 rill-c 在演练期间持续接单。
    final = {probe: client.get(f"/probes/{probe}") for probe in PROBES}
    for probe in PROBES:
        if final[probe]["accepted_samples"] != SAMPLES:
            raise RuntimeError(f"{probe} 封线推进后已接纳样本数发生变化")
    replay_status, replay, _ = client.exchange(
        f"/probes/{PROBES[0]}/batches", {"sequence": 1, "samples": _samples_sixty_four(0)})
    if replay_status != 200 or not replay.get("replayed"):
        raise RuntimeError("首批重投未返回原回执")
    if client.get(f"/probes/{PROBES[0]}")["accepted_samples"] != SAMPLES:
        raise RuntimeError("重投被重复计数")
    rill_c = client.get("/probes/rill-c")
    if rill_c["accepted_samples"] != sum(background_accepted) or rill_c["accepted_samples"] == 0:
        raise RuntimeError("背景探针已接纳样本数无法复核")

    return {
        "probes": list(PROBES),
        "initial_receipts": plan,
        "queries": QUERIES,
        "span_windows": SPAN,
        "p95_ms": round(p95, 3),
        "worst_ms": round(max(timings), 3),
        "budget_ms": P95_BUDGET_MS,
        "states_seen": seen,
        "final_coverage": {probe: {key: final[probe][key] for key in
                                   ("frontier", "earliest_retained", "accepted_samples")}
                           for probe in PROBES},
        "background_accepted_samples": rill_c["accepted_samples"],
        "background_batches": len(background_accepted),
        "last_report": report,
    }
