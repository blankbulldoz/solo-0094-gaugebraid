from bisect import bisect_left
from http import HTTPStatus
from urllib.parse import parse_qs

from .faults import Rejected, invalid
from .journal import CONTEXT_BUDGET
from .sample import integer

MAX_SLOW_SAMPLES = 25
MAX_SIDE = MAX_SLOW_SAMPLES - 1

GAP_LABELS = {
    "quiet": ("evidence_quiet", "该区间处于 quiet 档位，只聚合未写原始帧"),
    "rotated": ("evidence_rotated", "该区间所在的留证片已轮出，原始帧不再可读"),
    "boundary": ("evidence_boundary", "已到该探针已知的原始提交边界，此前没有接单记录"),
    "read_budget": ("evidence_budget",
                    f"本次查询原始留证读取达到 {CONTEXT_BUDGET // 1024} KiB 上限，剩余上下文未读取"),
    "lineage_pruned": ("evidence_pruned", "该区间早于进程内留证账目保留范围，证据不足"),
}


def query_params(query):
    values = parse_qs(query, keep_blank_values=True)
    if set(values) - {"sequence", "index", "before", "after"}:
        raise invalid("context_query", "上下文查询只接受 sequence、index、before、after")

    def one(name, low, high, required):
        if name not in values:
            if required:
                raise invalid("context_query", f"请提供慢操作身份参数 {name}")
            return None
        raw = values[name]
        if len(raw) != 1 or not raw[0].isascii() or not raw[0].isdigit():
            raise invalid("context_query", f"{name} 须为 {low} 至 {high} 的整数")
        return integer(int(raw[0]), name, low, high)

    sequence = one("sequence", 1, 2**53 - 1, True)
    index = one("index", 0, 511, True)
    before = one("before", 0, MAX_SIDE, False)
    after = one("after", 0, MAX_SIDE, False)
    before = 12 if before is None else before
    after = 12 if after is None else after
    if before + after > MAX_SIDE:
        raise invalid("context_window", f"前后样本合计不得超过 {MAX_SIDE} 条（含慢点共 {MAX_SLOW_SAMPLES} 条）")
    return sequence, index, before, after


def gap(kind, missing, **extra):
    code, detail = GAP_LABELS[kind]
    return {"gap": kind, "reason": code, "detail": detail, "missing": missing, **extra}


def context(station, probe, sequence, index, before, after):
    journal = station.journal
    rows = journal.lineage_rows(probe)
    if not rows:
        raise Rejected(HTTPStatus.NOT_FOUND, "unknown_probe_context", "该探针尚无接单记录")
    position = bisect_left([row.sequence for row in rows], sequence)
    if position == len(rows) or rows[position].sequence != sequence:
        oldest, newest = rows[0].sequence, rows[-1].sequence
        code = "evidence_pruned" if sequence < oldest else "evidence_unknown"
        raise Rejected(HTTPStatus.NOT_FOUND, code,
                       f"批段 {sequence} 不在可查留证账目中（当前 {oldest}–{newest}）")
    target = rows[position]
    if not 0 <= index < target.samples:
        raise invalid("context_index", f"下标须在 0 至 {target.samples - 1} 之间")
    if target.frame is None:
        raise Rejected(HTTPStatus.NOT_FOUND, "evidence_quiet",
                       f"批段 {sequence} 在 quiet 档位接纳，没有原始帧可查")
    if target.rotated:
        raise Rejected(HTTPStatus.NOT_FOUND, "evidence_rotated",
                       f"批段 {sequence} 的留证片已轮出，慢操作原始样本不再可读")

    # needed: {segment_name: {frame: 需要的样本下标集合}}
    needed: dict[str, dict] = {}

    def register(entry, indexes):
        needed.setdefault(entry.segment, {}).setdefault(entry.frame, set()).update(indexes)

    register(target, {index})

    # 慢操作所在帧内部先取邻接样本，剩余需求再沿探针原始提交顺序延伸到相邻
    # 批段。任一缺口都会截断收集，缺口两侧的样本绝不被当作相邻样本拼接。
    inside_pre = min(before, index)
    inside_post = min(after, target.samples - 1 - index)
    if inside_pre:
        register(target, range(index - inside_pre, index))
    if inside_post:
        register(target, range(index + 1, index + 1 + inside_post))

    # 帧内邻接样本只占用其实际数量；总缺口仍以 before/after 为准，由外侧批段补足。
    # 规划阶段用独立计数器，组装阶段再按相同名额重新展开。
    plan_pre = before - inside_pre
    pre_gap = None
    cursor = position - 1
    while plan_pre > 0 and cursor >= 0:
        entry = rows[cursor]
        if cursor == 0 and entry.sequence != 1:
            pre_gap = gap("lineage_pruned", plan_pre, boundary_sequence=entry.sequence)
            break
        if entry.frame is None:
            pre_gap = gap("quiet", plan_pre, revision=entry.revision,
                          quiet_sequence=entry.sequence)
            break
        if entry.rotated:
            pre_gap = gap("rotated", plan_pre, sequence=entry.sequence, frame=entry.frame)
            break
        take = min(plan_pre, entry.samples)
        register(entry, range(entry.samples - take, entry.samples))
        plan_pre -= take
        cursor -= 1
    if pre_gap is None and plan_pre > 0:
        pre_gap = gap("boundary", plan_pre, boundary_sequence=rows[0].sequence)

    plan_post = after - inside_post
    post_gap = None
    cursor = position + 1
    while plan_post > 0 and cursor < len(rows):
        entry = rows[cursor]
        if entry.frame is None:
            post_gap = gap("quiet", plan_post, revision=entry.revision,
                           quiet_sequence=entry.sequence)
            break
        if entry.rotated:
            post_gap = gap("rotated", plan_post, sequence=entry.sequence, frame=entry.frame)
            break
        take = min(plan_post, entry.samples)
        register(entry, range(0, take))
        plan_post -= take
        cursor += 1
    if post_gap is None and plan_post > 0:
        post_gap = gap("boundary", plan_post, boundary_sequence=rows[-1].sequence)

    frames, read_bytes, exhausted, missing_segments = journal.read_needed(needed, CONTEXT_BUDGET)
    if target.frame not in frames:
        if target.segment in missing_segments:
            raise Rejected(HTTPStatus.NOT_FOUND, "evidence_rotated",
                           f"批段 {sequence} 的留证片在查询期间轮出，请重新核对")
        raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_budget",
                       f"读取慢操作所在原始帧已达到本次查询的 {CONTEXT_BUDGET // 1024} KiB 上限")

    def sample_row(entry, row, offset, place):
        return {"position": place, "sequence": entry.sequence, "index": offset,
                "frame": entry.frame, "revision": entry.revision,
                "tick": row["tick"], "operation": row["operation"], "micros": row["micros"]}

    def planned_indexes(entry):
        return needed.get(entry.segment, {}).get(entry.frame, set())

    samples = []
    target_loaded = frames[target.frame][0]
    target_offsets = sorted(planned_indexes(target))
    target_at = target_offsets.index(index)

    # 前置：先取目标帧内慢点之前的样本，再从紧邻批段向更早帧延伸。
    pre_block = [sample_row(target, row, offset, "before")
                 for offset, row in zip(target_offsets[:target_at],
                                        target_loaded["samples"][:target_at])]
    remaining_before = before - inside_pre
    cursor = position - 1
    while remaining_before and cursor >= 0:
        entry = rows[cursor]
        if entry.frame is None or entry.rotated:
            break
        loaded = frames.get(entry.frame)
        if loaded is None:
            if pre_gap is None:
                kind = "rotated" if entry.segment in missing_segments else "read_budget"
                pre_gap = gap(kind, remaining_before, sequence=entry.sequence,
                              frame=entry.frame)
            break
        take = min(remaining_before, entry.samples)
        offsets = sorted(planned_indexes(entry))[-take:]
        frame_block = [sample_row(entry, row, offset, "before")
                       for offset, row in zip(offsets, loaded[0]["samples"])]
        pre_block = frame_block + pre_block
        remaining_before -= take
        cursor -= 1
    if remaining_before and pre_gap is None:
        pre_gap = gap("read_budget", remaining_before)
    samples.extend(pre_block)

    target_sample = target_loaded["samples"][target_at]
    samples.append(sample_row(target, target_sample, index, "slow"))

    # 后置：先取目标帧内慢点之后的样本，再向后继批段延伸。
    post_block = [sample_row(target, row, offset, "after")
                  for offset, row in zip(target_offsets[target_at + 1:],
                                         target_loaded["samples"][target_at + 1:])]
    remaining_after = after - inside_post
    cursor = position + 1
    while remaining_after and cursor < len(rows):
        entry = rows[cursor]
        if entry.frame is None or entry.rotated:
            break
        loaded = frames.get(entry.frame)
        if loaded is None:
            if post_gap is None:
                kind = "rotated" if entry.segment in missing_segments else "read_budget"
                post_gap = gap(kind, remaining_after, sequence=entry.sequence,
                               frame=entry.frame)
            break
        take = min(remaining_after, entry.samples)
        offsets = sorted(planned_indexes(entry))[:take]
        for offset, row in zip(offsets, loaded[0]["samples"]):
            post_block.append(sample_row(entry, row, offset, "after"))
        remaining_after -= take
        cursor += 1
    if remaining_after and post_gap is None:
        post_gap = gap("read_budget", remaining_after)
    samples.extend(post_block)

    gaps = [item for item in (pre_gap, post_gap) if item is not None]
    assert len(samples) <= MAX_SLOW_SAMPLES
    return {
        "probe": probe,
        "slow": {"sequence": sequence, "index": index, "frame": target.frame,
                 "revision": target.revision, "sample": target_sample},
        "requested": {"before": before, "after": after},
        "samples": samples,
        "gaps": gaps,
        "limits": {"max_samples_per_slow": MAX_SLOW_SAMPLES,
                   "read_budget_bytes": CONTEXT_BUDGET},
        "read": {"bytes": read_bytes, "budget_bytes": CONTEXT_BUDGET,
                 "budget_exhausted": exhausted or any(item["gap"] == "read_budget" for item in gaps),
                 "frames_read": len(frames), "segments_read": len(needed)},
        "last_frame": journal.metrics()["frames_written"],
    }
