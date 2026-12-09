from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from subprocess import PIPE, Popen, TimeoutExpired
from sys import executable
from time import monotonic, sleep

from .bench import drive
from .client import Client
from .demo import batch, slow_batch


def expect(client, path, status, data=None, *, raw=False):
    actual, result, _ = client.exchange(path, data, raw=raw)
    if actual != status:
        raise RuntimeError(f"{path}: 应返回 {status}，实际 {actual}: {result}")
    return result


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def context_path(sequence, index, before=12, after=12):
    return f"/probes/bench-x/context?sequence={sequence}&index={index}&before={before}&after={after}"


def ordered_samples(view):
    return [(row["sequence"], row["index"]) for row in view["samples"]]


def intake(client):
    route = "/probes/rill-a/batches"
    first = batch(1)
    receipt = expect(client, route, 201, first)
    replay = expect(client, route, 200, first)
    require(replay == {**receipt, "replayed": True}, "重投的回执不一致")
    expect(client, route, 409, batch(1, noise=3))
    expect(client, route, 409, batch(3))
    expect(client, route, 400, batch(2, 0))
    second = expect(client, route, 201, batch(2))
    require(second["evidence_frame"] == 2 and second["samples"] == 128, "拒绝或重投意外留证")
    return {"initial": receipt, "replay": replay, "next": second}


def windows(client):
    probe = "/probes/rill-b"
    rows = [{"tick": 63, "operation": "read", "micros": 64},
            {"tick": 64, "operation": "read", "micros": 65}]
    expect(client, probe + "/batches", 201, {"sequence": 1, "samples": rows})
    state = expect(client, probe + "/frontier", 200, {"frontier": 64})
    require([row["sealed"] for row in state["windows"]] == [True, False], "封线两侧状态有误")
    require(state["windows"][0]["operations"]["read"]["counts"][0] == 1, "延迟桶边界有误")
    expect(client, probe + "/frontier", 409, {"frontier": 0})
    expect(client, probe + "/batches", 409, {"sequence": 2, "samples": rows})
    expect(client, probe + "/batches", 409, batch(2, tick=1088))
    same = client.get(probe)
    require(same["last"]["sequence"] == 1 and same["windows"] == state["windows"], "拒绝的批段改变了统计或回执")
    after = expect(client, probe + "/frontier", 200, {"frontier": 576})
    require([row["start"] for row in after["windows"]] == [64], "淘汰越界")
    return {"sealed": state, "retained": after["windows"]}


def evidence(client):
    route = "/probes/shoal-a/batches"
    for seq in range(1, 9):
        expect(client, route, 201, batch(seq, 512))
    medium = client.get("/medium")
    tail = client.get("/evidence?limit=16")
    sequences = [row["sequence"] for row in tail["frames"]]
    require(medium["segments"] == 2 and medium["frames_written"] == 8, "留证片段或累计量有误")
    require(1 < sequences[0] < 8 and sequences[-1] == 8, "未轮出旧片段或末帧丢失")
    require(all(len(row["samples"]) == 512 for row in tail["frames"]), "轮转留下不完整帧")
    expect(client, "/evidence?limit=17", 400)
    return {"medium": medium, "retained_sequences": sequences}


def online(client):
    initial = client.get("/live")["process"]
    expect(client, "/restore", 409, {"expected": 1})
    expect(client, "/publish", 400, {"expected": 1, "profile": {"mode": "absent"}})
    status, edition, _ = client.tune("forensic")
    require(status == 200 and edition["revision"] == 2, "无法发布运行中策略")
    repeated = client.tune("forensic")[1]
    require(repeated == edition, "相同配置多发布了一次")
    with ThreadPoolExecutor(max_workers=1) as pool:
        traffic = pool.submit(drive, client, ("rill-a", "rill-b", "rill-c"), 24, 512)
        deadline = monotonic() + 5
        observed = []
        while not traffic.done() and monotonic() < deadline:
            observed = client.get("/live")["active"]
            if observed:
                break
            sleep(.001)
        require(observed, "本次演练未观察到批段与策略更新重叠")
        restored = expect(client, "/restore", 200, {"expected": 2})
        result = traffic.result()
    expect(client, "/restore", 409, {"expected": 2})
    current = client.get("/live")["process"]
    require(current["instance"] == initial["instance"] and current["pid"] == initial["pid"], "采集进程改变")
    require(result["status"] == {201: 72} and set(result["revisions"]) == {2, 3}, "在线发布窗口内接单异常")
    require(restored["profile"]["mode"] == "bundle", "复原档位不符")
    return {"inflight_at_cutover": observed, "traffic": result, "process": current}


def pressure(client):
    require(client.tune("forensic", 1)[0] == 200, "未能设置接纳上限")
    with ThreadPoolExecutor(max_workers=8) as pool:
        calls = [pool.submit(client.exchange, f"/probes/{name}/batches", batch(1, 512))
                 for name in client.get("/live")["probes"]]
        results = [job.result()[0] for job in calls]
    require(429 in results and 201 in results and set(results) == {201, 429}, "未覆盖接纳饱和边界")
    for name, status in zip(client.get("/live")["probes"], results):
        if status == 429:
            expect(client, f"/probes/{name}/batches", 201, batch(1, 512))
    return {"first_wave": results}


def workbench(client):
    page = expect(client, "/", 200, raw=True)
    require("在线观测".encode() in page, "工作台缺少主界面")
    for file in ("theme.css", "layout.css", "workbench.js", "http.js", "plot.js", "overview.js", "operations.js", "evidence.js", "context.js"):
        require(expect(client, f"/panel/{file}", 200, raw=True), f"工作台资源为空: {file}")
    spot = client.get("/probes/bench-x")
    require(not spot["windows"] and spot["last"] is None, "空拍窗出现虚构样本")
    expect(client, "/probes/unknown", 404)
    return {"client": "HTML workbench", "empty_probe": spot["probe"]}


def context(client):
    route = "/probes/bench-x/batches"
    size = 192
    receipts = {}

    def submit(sequence, slow_index):
        result = expect(client, route, 201, slow_batch(sequence, size, slow_index=slow_index))
        receipts[sequence] = result
        return result

    def view(sequence, index, before=12, after=12):
        return client.get(context_path(sequence, index, before, after))

    def identities(view_result):
        return [(row["sequence"], row["index"]) for row in view_result["samples"]]

    # 1) 慢操作位于批段首（序号 2，下标 0）：前 12 条来自上一批尾部；慢点
    #    之后的 12 条是同批下标 1..12，整体严格按探针原始提交顺序排列。
    submit(1, 0)
    submit(2, 0)
    submit(3, 8)
    head = view(2, 0)
    require(head["slow"]["sequence"] == 2 and head["slow"]["index"] == 0
            and head["slow"]["sample"]["micros"] >= 5_000_000, "慢操作身份不正确")
    expect_order = [(1, size - 12 + i) for i in range(12)] + [(2, i) for i in range(13)]
    require(identities(head) == expect_order, "批段首部慢点的上下文顺序有误")
    require([row["position"] for row in head["samples"]] == ["before"] * 12 + ["slow"] + ["after"] * 12,
            "上下文缺少前后位置标注")
    require(not head["gaps"], "已保留区间不应出现缺口")
    require(head["read"]["bytes"] <= head["read"]["budget_bytes"] == 256 * 1024,
            "单次查询读取超出 256 KiB 预算")
    require(len(head["samples"]) <= 25, "单个慢点返回超过 25 条样本")

    # 2) 慢操作位于批段尾（序号 4，下标 191）：其前 12 条是同批下标 179..190，
    #    慢点之后的 12 条全部来自下一批首部，严格按原始提交顺序排列。
    submit(4, size - 1)
    submit(5, 4)
    tail = view(4, size - 1)
    tail_order = [(4, size - 13 + i) for i in range(13)] + [(5, i) for i in range(12)]
    require(identities(tail) == tail_order, "批段尾部慢点的上下文顺序有误")
    require(not tail["gaps"], "跨批段上下文被误判为缺口")
    require(tail["slow"]["frame"] == receipts[4]["evidence_frame"], "慢点帧号与回执不一致")

    # 3) 同一批内相邻两个慢操作（序号 8，下标 40 与 48，相距 8 个样本）的
    #    上下文重叠，且重叠样本指向同一原始帧、内容完全相同。
    submit(6, 40)
    submit(7, 0)
    dual = slow_batch(8, size, slow_index=40)
    dual["samples"][48]["micros"] = 5_000_000
    dual["samples"][48]["operation"] = "flush"
    expect(client, route, 201, dual)
    left = view(8, 40)
    right = view(8, 48)
    left_neighbors = {(row["sequence"], row["index"]): row for row in left["samples"]
                      if row["position"] != "slow"}
    right_neighbors = {(row["sequence"], row["index"]): row for row in right["samples"]
                       if row["position"] != "slow"}
    overlap = set(left_neighbors) & set(right_neighbors)
    require(overlap, "相邻慢操作的上下文没有重叠")
    for key in overlap:
        require(left_neighbors[key]["frame"] == right_neighbors[key]["frame"]
                and left_neighbors[key]["tick"] == right_neighbors[key]["tick"]
                and left_neighbors[key]["micros"] == right_neighbors[key]["micros"],
                "重叠上下文未指向同一原始样本")
    # 两个慢点相距 8：右侧慢点落在左侧慢点的后置窗口内。
    require((8, 48) in set(left_neighbors), "相邻慢点没有出现在彼此的上下文里")
    # 同一原始帧在两份上下文里的帧号一致。
    require({row["frame"] for row in left["samples"]}
            & {row["frame"] for row in right["samples"]}, "两份上下文未共享留证帧")

    # 4) 下一批到达后再次核对同一慢操作：上下文稳定，帧号持续推进。
    before_frame = client.get("/medium")["frames_written"]
    submit(9, 8)
    recheck = view(4, size - 1)
    after_frame = client.get("/medium")["frames_written"]
    require(identities(recheck) == tail_order and recheck["slow"]["frame"] == tail["slow"]["frame"],
            "新批到达后同一慢操作的上下文发生漂移")
    require(after_frame > before_frame, "查询期间帧号没有继续推进")

    # 5) 跨留证片：小片段预算下继续投递，确认能同时读到两个保留片的帧。
    medium = client.get("/medium")
    require(medium["segments"] == 2, "测试未形成两个保留留证片")
    cross = None
    for sequence in range(1, 10):
        candidate = view(sequence, 0)
        frames = {row["frame"] for row in candidate["samples"]}
        if candidate["read"]["segments_read"] == 2 and len(frames) > 1:
            cross = candidate
            break
    require(cross is not None, "未能跨留证片查到上下文")
    require(cross["read"]["bytes"] <= 256 * 1024 and len(cross["samples"]) <= 25,
            "跨片查询违反读取上限")

    # 6) quiet 缺口：用回执确认无帧，再查上下文，缺口须标明 quiet 且不拼接。
    expect(client, "/publish", 200,
           {"expected": client.get("/live")["edition"]["revision"],
            "profile": {"mode": "quiet", "max_inflight": 6, "max_samples": 512}})
    quiet_receipts = [expect(client, route, 201, slow_batch(seq, size, slow_index=0))
                      for seq in (10, 11)]
    require(all(row["evidence_frame"] is None for row in quiet_receipts), "quiet 批段不应产生帧")
    expect(client, "/publish", 200,
           {"expected": client.get("/live")["edition"]["revision"],
            "profile": {"mode": "bundle", "max_inflight": 6, "max_samples": 512}})
    submit(12, 5)
    quiet_gap = view(12, 5)
    require(quiet_gap["gaps"] and quiet_gap["gaps"][0]["gap"] == "quiet"
            and quiet_gap["gaps"][0]["reason"] == "evidence_quiet",
            "quiet 区间未标明缺口原因")
    require(all(row["sequence"] not in (10, 11) for row in quiet_gap["samples"]),
            "跨 quiet 缺口的样本被当成相邻样本")
    status, body, _ = client.exchange(context_path(11, 0))
    require(status == 404 and body["error"] == "evidence_quiet",
            "quiet 批段的慢操作应明确无原始帧可查")

    # 7) 轮转缺口：继续投递直到序号 1 所在旧片确实轮出，缺口标明 rotated。
    rotated_sequence = receipts[1]["sequence"]
    seq = 13
    status = 200
    body = None
    while seq < 40:
        status, body, _ = client.exchange(context_path(rotated_sequence, 0))
        if status == 404 and body.get("error") == "evidence_rotated":
            break
        submit(seq, 0)
        seq += 1
    # 若目标慢操作本身已轮出，应得到明确的 404；否则其前置上下文应带 rotated 缺口。
    if status == 404:
        require(body["error"] == "evidence_rotated", "轮出目标的错误原因不正确")
        rotated_view = None
    else:
        require(status == 200, f"轮出场景返回异常状态 {status}")
        rotated_view = body
        kinds = {item["gap"] for item in body["gaps"]}
        require("rotated" in kinds, "旧片轮出后上下文缺少轮出缺口标注")
        require("quiet" not in kinds, "轮出缺口与 quiet 缺口混淆")
        require(all(row["sequence"] >= rotated_sequence for row in body["samples"]),
                "轮出缺口两侧样本被拼接")
    # 选一个仍在保留两片内的近期序号，供后续在线与边界检查使用。
    probe_state = client.get("/probes/bench-x")
    live_sequence = probe_state["last"]["sequence"]
    boundary_view = client.get(context_path(live_sequence, 0, 0, 0))
    require(len(boundary_view["samples"]) == 1, "零上下文应只返回慢操作本身")

    # 8) 查询期间继续接单、帧号持续推进（同实例）。
    identity_first = client.get("/live")["process"]
    with ThreadPoolExecutor(max_workers=1) as pool:
        traffic = pool.submit(drive, client, ("rill-c",), 6, 256)
        mid = client.get("/medium")["frames_written"]
        probe_view = client.get(context_path(live_sequence, 0))
        traffic.result()
    identity_last = client.get("/live")["process"]
    require(identity_first["instance"] == identity_last["instance"]
            and identity_first["pid"] == identity_last["pid"], "查询期间实例身份改变")
    require(client.get("/medium")["frames_written"] >= mid, "查询期间接单没有推进帧号")
    require(probe_view["read"]["bytes"] <= 256 * 1024, "在线查询读取超预算")

    # 9) 输入边界与上限。
    expect(client, context_path(live_sequence, 5, before=25), 400)
    expect(client, f"/probes/bench-x/context?sequence={live_sequence}&index=5&after=x", 400)
    expect(client, f"/probes/bench-x/context?sequence={live_sequence}", 400)
    expect(client, "/probes/bench-y/context?sequence=1&index=0", 404)
    require(len(boundary_view["samples"]) == 1, "零上下文应只返回慢操作本身")
    return {"head_context": head["samples"][:2], "overlap_samples": len(overlap),
            "quiet_gap": quiet_gap["gaps"][0], "rotated_target": rotated_sequence,
            "rotated_view": "404" if rotated_view is None else "gapped",
            "max_read_bytes": max(head["read"]["bytes"], tail["read"]["bytes"],
                                  cross["read"]["bytes"], probe_view["read"]["bytes"])}


CHECKS = {"intake": intake, "windows": windows, "evidence": evidence,
          "online": online, "pressure": pressure, "workbench": workbench,
          "context": context}



def run_local(name):
    with TemporaryDirectory(prefix="gaugebraid-workflow-") as temp, Popen(
            [executable, "-m", "gaugebraid", "--port", "0", "--data", temp, "--segment-kib", "64"],
            stdout=PIPE, text=True) as server:
        try:
            address = server.stdout.readline().strip().removeprefix("脉栅 HTTP ")
            if not address.startswith("127.0.0.1:"):
                raise RuntimeError("接收站未启动")
            return CHECKS[name](Client("http://" + address))
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except TimeoutExpired:
                server.kill()
                server.wait(timeout=5)
