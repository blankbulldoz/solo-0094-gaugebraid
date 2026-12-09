from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from tempfile import TemporaryDirectory
from subprocess import PIPE, Popen, TimeoutExpired
from sys import executable
from time import monotonic, sleep

from .batches import Batch, json_bytes
from .bench import drive
from .client import Client
from .demo import batch
from .frames import encode_frame


def expect(client, path, status, data=None, *, raw=False):
    actual, result, _ = client.exchange(path, data, raw=raw)
    if actual != status:
        raise RuntimeError(f"{path}: 应返回 {status}，实际 {actual}: {result}")
    return result


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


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
    for file in ("theme.css", "layout.css", "workbench.js", "http.js", "plot.js", "overview.js", "operations.js", "evidence.js"):
        require(expect(client, f"/panel/{file}", 200, raw=True), f"工作台资源为空: {file}")
    spot = client.get("/probes/bench-x")
    require(not spot["windows"] and spot["last"] is None, "空拍窗出现虚构样本")
    expect(client, "/probes/unknown", 404)
    return {"client": "HTML workbench", "empty_probe": spot["probe"]}


def frame_digest(payload):
    decoded = Batch.decode(payload)
    return decoded.digest, len(encode_frame(1, "bench-y", decoded, 1))


def retention(client):
    route = "/probes/bench-y/batches"
    limit = 80 * 1024
    # 先核对这批样本的单个完整留证帧确实能放进 80 KiB（帧为 NDJSON 单行，含行尾）。
    _digest, wire_size = frame_digest(batch(1, 512))
    require(wire_size <= limit, f"单帧 {wire_size} 字节已超过 80 KiB，无法收紧")

    medium_before = client.get("/medium")
    require(medium_before["retention_revision"] == 0 and medium_before["bytes_written"] == 0, "新实例保留量代次初始值有误")

    # 阶段一：默认单片限额下连续 24 个 512 样本批段，直至发生轮转。
    rotated = False
    for seq in range(1, 25):
        expect(client, route, 201, batch(seq, 512, noise=seq))
        medium = client.get("/medium")
        rotated = rotated or medium["segments"] == 2
        require(medium["bytes_retained"] <= medium["retention_budget"], "默认限额下实际占用越界")
    medium = client.get("/medium")
    require(rotated and medium["segments"] == 2, "24 批未触发轮转或片段数异常")
    require(medium["frames_evicted"] > 0, "旧片已删但未标记轮出帧")
    written_phase_one = medium["bytes_written"]

    # 持续接单期间把实例保留量原地收紧到 80 KiB。
    tightened = client.retention(80)[1]
    require(tightened["retention_budget"] == limit and tightened["retention_revision"] == 1, "收紧未生效")
    require(tightened["bytes_retained"] <= limit, "收紧完成后实际占用仍超过 80 KiB")
    require(tightened["segments"] <= 2, "收紧后保留片段数异常")
    # 压缩按整帧进行：保留边界内帧号连续且每帧完整，边界外明确不可读。
    if tightened["first_retained_frame"] is not None:
        marks = list(range(tightened["first_retained_frame"], tightened["frames_written"] + 1))
        for mark in marks:
            status, row, _ = client.frame(mark)
            require(status == 200 and len(row["samples"]) == 512, f"收紧后保留帧 #{mark} 不完整")
        if tightened["first_retained_frame"] > 1:
            status_gone, body_gone, _ = client.frame(tightened["first_retained_frame"] - 1)
            require(status_gone == 410 and body_gone["error"] == "frame_evicted", "压缩轮出的帧未明确不可读")
    # 累计写入量单独记录，不能因收紧而回退。
    require(tightened["bytes_written"] == written_phase_one, "收紧动作改动了累计写入量")
    expect(client, "/medium/retention", 409, {"expected": 0, "kib": 80})
    expect(client, "/medium/retention", 400, {"expected": 1, "kib": 63})
    expect(client, "/medium/retention", 400, {"expected": 1, "kib": 8193})
    same = client.retention(80)[1]
    require(same["retention_revision"] == 1, "相同保留量重投生成了新代次")

    # 阶段二：同工况再连续 24 次接单，每次完成时卷中留证片逻辑长度合计不得超过 80 KiB。
    overflow = []
    for seq in range(25, 49):
        expect(client, route, 201, batch(seq, 512, noise=seq))
        medium = client.get("/medium")
        if medium["bytes_retained"] > limit:
            overflow.append((seq, medium["bytes_retained"]))
        # 用可读帧行（含换行）的逻辑长度独立复核卷上合计。
        tail = client.get("/evidence?limit=16")
        logical = sum(len(json_bytes(row)) + 1 for row in tail["frames"])
        if logical > limit or logical != medium["bytes_retained"]:
            overflow.append((seq, logical, medium["bytes_retained"]))
    require(not overflow, f"收紧后接单期间占用越界或统计不符: {overflow}")

    medium = client.get("/medium")
    require(medium["bytes_written"] > written_phase_one, "累计写入量未随接单继续增长")
    require(medium["bytes_written"] >= 48 * wire_size, "累计写入量少于全部已写帧")

    # 仍能读出最新一条完整帧，并与回执逐项核对。
    latest_receipt = client.get("/probes/bench-y")["last"]
    status, frame, _ = client.frame(latest_receipt["evidence_frame"])
    require(status == 200, "最新留证帧不可读")
    require(frame["frame"] == latest_receipt["evidence_frame"] and frame["sequence"] == latest_receipt["sequence"],
            "最新帧与回执帧号或序号不一致")
    require(frame["probe"] == "bench-y" and len(frame["samples"]) == latest_receipt["samples"], "最新帧内容不完整")
    require(sha256(json_bytes(frame["samples"])).hexdigest() == latest_receipt["digest"], "最新帧摘要与回执不符")

    # 已有读者在收紧期间遇到被回收的证据：完整可读，或明确得到不可读结论。
    gone = medium["frames_evicted"]
    require(gone >= 1, "收紧后没有任何帧被回收")
    status_gone, body_gone, _ = client.frame(gone)
    require(status_gone == 410 and body_gone["error"] == "frame_evicted", "已回收帧未明确告知不可读")
    status_unknown, body_unknown, _ = client.frame(medium["frames_written"] + 1)
    require(status_unknown == 404 and body_unknown["error"] == "frame_unknown", "不存在的帧号应答有误")
    status_first, first, _ = client.frame(medium["first_retained_frame"])
    require(status_first == 200 and first["frame"] == medium["first_retained_frame"], "保留边界内的帧应完整可读")

    # 在线先收紧再放宽，期间继续接单；已轮出的帧不能重新出现，直方图与正式接单连续。
    before_window = client.get("/probes/bench-y")
    with ThreadPoolExecutor(max_workers=1) as pool:
        traffic = pool.submit(drive, client, ("bench-y",), 12, 512)
        deadline = monotonic() + 5
        observed = False
        while not traffic.done() and monotonic() < deadline:
            if client.get("/live")["active"]:
                observed = True
                break
            sleep(.001)
        tight = client.retention(64)[1]
        require(tight["retention_budget"] == 64 * 1024 and tight["bytes_retained"] <= 64 * 1024, "在线收紧未即时裁剪")
        wide = client.retention(128)[1]
        require(wide["retention_budget"] == 128 * 1024 and wide["retention_revision"] == 3, "在线放宽未生效")
        result = traffic.result()
    require(observed, "未观察到保留量调整与在途接单重叠")
    require(result["status"] == {201: 12}, "保留量调整窗口内接单中断")
    medium = client.get("/medium")
    status_after, _body, _ = client.frame(gone)
    require(status_after == 410, "放宽后已轮出的帧重新出现")
    after_window = client.get("/probes/bench-y")
    require(after_window["last"]["sequence"] == before_window["last"]["sequence"] + 12, "正式接单位置不连续")
    before_counts = sum(dist["samples"] for win in before_window["windows"] for dist in win["operations"].values())
    after_counts = sum(dist["samples"] for win in after_window["windows"] for dist in win["operations"].values())
    require(after_counts == before_counts + 12 * 512, "直方图样本量不连续")
    # 放宽只允许后续新帧占用更多空间，旧帧不可复活。
    require(medium["frames_evicted"] >= gone, "放宽后帧保留边界异常倒退")
    return {"frame_bytes": wire_size, "rotated_before_tighten": rotated,
            "tight_medium": tightened, "final_medium": medium,
            "latest_frame": frame["frame"], "evicted_frame": gone, "traffic": result}


CHECKS = {"intake": intake, "windows": windows, "evidence": evidence,
          "online": online, "pressure": pressure, "workbench": workbench,
          "retention": retention}


def run_local(name):
    # 留证收紧演练走默认 128 KiB 单片限额（默认保留总量 256 KiB），
    # 收紧到 80 KiB 时同时覆盖活动片按帧边界原地压缩；
    # 其余工作流沿用 64 KiB 限额，以便少量批段即可观察轮转。
    segment_kib = 128 if name == "retention" else 64
    with TemporaryDirectory(prefix="gaugebraid-workflow-") as temp, Popen(
            [executable, "-m", "gaugebraid", "--port", "0", "--data", temp,
             "--segment-kib", str(segment_kib)],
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
