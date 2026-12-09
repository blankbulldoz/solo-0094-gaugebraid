from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from tempfile import TemporaryDirectory
from subprocess import PIPE, Popen, TimeoutExpired
from sys import executable
from threading import Barrier
from time import monotonic, sleep

from .bench import drive
from .client import Client
from .demo import batch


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


def storm(client):
    """Duplicate retry storm under forensic and a two-batch in-flight quota.

    Eight identical copies of one 512-sample batch race on bench-x while a
    normal bench-y batch is interleaved; nine more rounds repeat that, then ten
    rounds replace four copies with same-sequence different content. Only a
    fresh sequence reserves a ticket, so all copies of an in-flight valid order
    converge on one official receipt and the other probe keeps its own slot.
    """
    from .batches import Batch

    face = client.get("/live")["process"]
    origin = {"instance": face["instance"], "pid": face["pid"],
              "start_ticks": face["linux"].get("start_ticks")}
    require(client.tune("forensic", 2)[0] == 200, "未能设置 forensic 与两笔在途额度")

    cursor = {"bench-x": 0, "bench-y": 0}
    accepted = {"bench-x": 0, "bench-y": 0}
    frames = client.get("/medium")["frames_written"]
    mirror_status = Counter()
    conflict_status = Counter()
    bench_y_ms = []
    cutover = None

    def digest(payload):
        return Batch.decode(payload).digest

    def send(probe, payload):
        return client.exchange(f"/probes/{probe}/batches", payload)

    def wave(copies, y_payload, observe=None):
        gate = Barrier(len(copies))

        def x_one(payload):
            gate.wait(timeout=10)
            return send("bench-x", payload)

        with ThreadPoolExecutor(max_workers=len(copies) + 1) as pool:
            x_jobs = [pool.submit(x_one, payload) for payload in copies]
            y_job = pool.submit(send, "bench-y", y_payload)
            seen = observe(copies[0]["sequence"]) if observe else None
            x_rows = [job.result() for job in x_jobs]
            y_row = y_job.result()
        bench_y_ms.append(y_row[2])
        return x_rows, y_row, seen

    def observe_and_publish(sequence):
        deadline = monotonic() + 5
        while monotonic() < deadline:
            state = client.get("/live")
            old = state["edition"]["revision"]
            active = [t for t in state["active"] if t["probe"] == "bench-x" and t["sequence"] == sequence]
            if active:
                require(active[0]["revision"] == old, "在途批段没有固定原代次")
                status, edition, _ = client.exchange(
                    "/publish", {"expected": old, "profile": {"mode": "bundle", "max_inflight": 2,
                                                              "max_samples": 512}})
                require(status == 200 and edition["revision"] == old + 1, "在线发布未得到新代次")
                return {"ticket": active[0], "edition": edition}
        raise RuntimeError("未在 /live 看到旧代次的在途批段")

    def settle(label, expect_frames):
        nonlocal frames
        state = client.get("/medium")["frames_written"]
        require(state == frames + expect_frames, f"{label}: 留证帧数增加 {state - frames}，应增加 {expect_frames}")
        frames = state
        for probe in ("bench-x", "bench-y"):
            body = client.get(f"/probes/{probe}")
            require(body["last"]["sequence"] == cursor[probe], f"{label}: {probe} 游标不精确")
            total = sum(row["samples"] for window in body["windows"]
                        for row in window["operations"].values())
            require(total == accepted[probe] * 512, f"{label}: {probe} 总样本数不精确")

    for round_no in range(1, 11):
        cursor["bench-x"] += 1
        cursor["bench-y"] += 1
        x_payload = batch(cursor["bench-x"], 512, noise=40 + round_no)
        y_payload = batch(cursor["bench-y"], 512, noise=900 + round_no)
        hook = observe_and_publish if round_no == 10 else None
        x_rows, y_row, seen = wave([x_payload] * 8, y_payload, hook)
        for row in x_rows:
            require(row[0] in (201, 200), f"mirror {round_no}: 副本得到 {row[0]}")
            require(row[1]["replayed"] == (row[0] == 200), f"mirror {round_no}: 回放标记不符")
        winners = [row[1] for row in x_rows if row[0] == 201]
        require(len(winners) == 1, f"mirror {round_no}: 同内容副本产生 {len(winners)} 张原回执")
        official = winners[0]
        require(all(row[1] == {**official, "replayed": True} for row in x_rows if row[0] == 200),
                f"mirror {round_no}: 重投未复用同一张回执")
        require(sum(row[0] == 201 for row in x_rows) == 1, f"mirror {round_no}: 原样重投重复计数")
        require(y_row[0] == 201 and y_row[1]["samples"] == 512, f"mirror {round_no}: 另一探针未独立接单")
        mirror_status.update(row[0] for row in x_rows)
        accepted["bench-x"] += 1
        accepted["bench-y"] += 1
        if round_no == 10:
            old = seen["ticket"]["revision"]
            require(all(row[1]["revision"] == old for row in x_rows), "风暴回执未使用原接纳代次")
            require(official["revision"] == old, "旧单结果与原接纳代次不符")
            cursor["bench-x"] += 1
            status, fresh, _ = send("bench-x", batch(cursor["bench-x"], 512, noise=940))
            require(status == 201 and fresh["revision"] == old + 1, "发布确认后的新单未使用新代次")
            accepted["bench-x"] += 1
            status, edition, _ = client.exchange("/restore", {"expected": old + 1})
            require(status == 200 and edition["revision"] == old + 2 and edition["profile"]["mode"] == "forensic",
                    "复原后代次未继续递增")
            cutover = {"instance": origin["instance"], "observed": seen["ticket"],
                       "published": seen["edition"], "old_receipt": official,
                       "new_receipt": fresh, "restored": edition}
            settle(f"mirror {round_no}", 3)
        else:
            settle(f"mirror {round_no}", 2)

    for round_no in range(1, 11):
        cursor["bench-x"] += 1
        cursor["bench-y"] += 1
        good = batch(cursor["bench-x"], 512, noise=200 + round_no)
        drift = batch(cursor["bench-x"], 512, noise=201 + round_no)
        y_payload = batch(cursor["bench-y"], 512, noise=800 + round_no)
        x_rows, y_row, _ = wave([good] * 4 + [drift] * 4, y_payload)
        submitted = [good] * 4 + [drift] * 4
        require(sum(row[0] == 201 for row in x_rows) == 1, f"conflict {round_no}: 未产生唯一接单")
        official = next(row[1] for row in x_rows if row[0] == 201)
        require(all(row[1] == {**official, "replayed": True} for row in x_rows if row[0] == 200),
                f"conflict {round_no}: 胜出内容的重投回执不一致")
        require(sum(row[0] == 200 for row in x_rows) == 3, f"conflict {round_no}: 胜出内容重投计数有误")
        for payload, row in zip(submitted, x_rows):
            if row[0] == 201:
                require(digest(payload) == official["digest"], f"conflict {round_no}: 接单内容不符")
            elif row[0] == 200:
                require(digest(payload) == official["digest"], f"conflict {round_no}: 重投内容不符")
        rejected = [row[1] for row in x_rows if row[0] == 409]
        require(len(rejected) == 4 and all(row["error"] == "sequence_conflict" for row in rejected),
                f"conflict {round_no}: 同序异内容未按冲突拒绝")
        require(y_row[0] == 201 and y_row[1]["samples"] == 512, f"conflict {round_no}: 另一探针未独立接单")
        conflict_status.update(row[0] for row in x_rows)
        accepted["bench-x"] += 1
        accepted["bench-y"] += 1
        settle(f"conflict {round_no}", 2)
        require(client.get("/probes/bench-x")["last"]["digest"] == official["digest"],
                f"conflict {round_no}: 游标回执被异内容覆盖")

    after = client.get("/live")["process"]
    require(after["instance"] == origin["instance"] and after["pid"] == origin["pid"],
            "演练期间采集进程改变")
    durations = sorted(bench_y_ms)
    p95 = round(durations[ceil(len(durations) * .95) - 1], 3)
    require(p95 <= 120, f"bench-y p95 为 {p95} ms，超过 120 ms")
    require(frames == accepted["bench-x"] + accepted["bench-y"], "留证帧数与成功接单数不符")
    return {"rounds": {"mirror": 10, "conflict": 10}, "instance": origin,
            "mirror_status": dict(mirror_status), "conflict_status": dict(conflict_status),
            "accepted": accepted, "frames_written": frames, "bench_y_p95_ms": p95,
            "bench_y_worst_ms": round(max(durations), 3), "cutover": cutover, "process": after}


def workbench(client):
    page = expect(client, "/", 200, raw=True)
    require("在线观测".encode() in page, "工作台缺少主界面")
    for file in ("theme.css", "layout.css", "workbench.js", "http.js", "plot.js", "overview.js", "operations.js", "evidence.js"):
        require(expect(client, f"/panel/{file}", 200, raw=True), f"工作台资源为空: {file}")
    spot = client.get("/probes/bench-x")
    require(not spot["windows"] and spot["last"] is None, "空拍窗出现虚构样本")
    expect(client, "/probes/unknown", 404)
    return {"client": "HTML workbench", "empty_probe": spot["probe"]}


CHECKS = {"intake": intake, "windows": windows, "evidence": evidence,
          "online": online, "pressure": pressure, "workbench": workbench,
          "storm": storm}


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
