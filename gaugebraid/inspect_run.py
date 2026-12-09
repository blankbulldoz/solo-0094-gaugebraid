from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from subprocess import PIPE, Popen, TimeoutExpired
from sys import executable
from time import monotonic, sleep

from .bench import drive
from .client import Client
from .demo import batch
from .handoff import handoff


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
    for file in ("theme.css", "layout.css", "workbench.js", "http.js", "plot.js", "overview.js", "operations.js", "evidence.js", "handoff.js"):
        require(expect(client, f"/panel/{file}", 200, raw=True), f"工作台资源为空: {file}")
    spot = client.get("/probes/bench-x")
    require(not spot["windows"] and spot["last"] is None, "空拍窗出现虚构样本")
    expect(client, "/probes/unknown", 404)
    return {"client": "HTML workbench", "empty_probe": spot["probe"]}


def cover(client):
    """Agent-side handoff checks: bundle, rotated and quiet cases under live traffic."""
    return handoff(client)


CHECKS = {"intake": intake, "windows": windows, "evidence": evidence,
          "online": online, "pressure": pressure, "workbench": workbench,
          "cover": cover}
# The handoff check keeps 512-sample frames in two rotating segments, so it
# needs the default 128 KiB budget; the rotation check needs tight segments.
BUDGETS = {"cover": 128}


def run_local(name, *, segment_kib=None):
    segment_kib = segment_kib or BUDGETS.get(name, 64)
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
