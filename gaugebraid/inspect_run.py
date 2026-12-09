from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from subprocess import PIPE, Popen, TimeoutExpired
from sys import executable
from time import monotonic, sleep

from .bench import drive
from .client import Client
from .demo import batch


def expect(client, path, status, data=None, *, raw=False, timeout=5):
    actual, result, _ = client.exchange(path, data, raw=raw, timeout=timeout)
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
    for file in ("theme.css", "layout.css", "workbench.js", "http.js", "plot.js", "overview.js", "operations.js", "evidence.js", "observation.js"):
        require(expect(client, f"/panel/{file}", 200, raw=True), f"工作台资源为空: {file}")
    spot = client.get("/probes/bench-x")
    require(not spot["windows"] and spot["last"] is None, "空拍窗出现虚构样本")
    expect(client, "/probes/unknown", 404)
    return {"client": "HTML workbench", "empty_probe": spot["probe"]}


PROBES = ("rill-a", "rill-b", "rill-c")
BATCHES = 36
SIZE = 512


def start_observation(client, budget_kib):
    return expect(client, "/observation/start", 200,
                  {"candidate_mode": "forensic", "budget_kib": budget_kib})


def check_full_round(report, run, session_id):
    require(report["session"] == session_id and report["state"] == "stopped", "对照场次状态异常")
    require(run["status"] == {201: BATCHES * len(PROBES)}, "三路正式接单未全数成功")
    require(run["p95_ms"] <= 150, f"客户端 p95 超限: {run['p95_ms']} ms")
    require(run["accepted_samples"] == BATCHES * SIZE * len(PROBES), "正式接纳样本量不符")
    receipts = {(row["probe"], row["receipt"]["sequence"]): row["receipt"] for row in run["rows"]}
    total_completed = 0
    for name in PROBES:
        ledger = report["probes"][name]
        require(ledger["attempted"] == BATCHES and ledger["completed"] == BATCHES,
                f"{name} 对照未逐笔完成")
        require(ledger["original_samples"] == BATCHES * SIZE, f"{name} 原始样本量核对失败")
        require(ledger["missing_ranges"] == [], f"{name} 出现未获得候选结果的范围")
        require(ledger["completed_ranges"] == [[1, BATCHES]], f"{name} 完成范围不连续")
        for entry in ledger["entries"]:
            receipt = receipts[(name, entry["sequence"])]
            require(entry["samples"] == SIZE == receipt["samples"], "对照记录的原始样本量不符")
            require(entry["digest"] == receipt["digest"], "候选帧摘要与正式回执不一致")
            require(entry["official_frame"] == receipt["evidence_frame"], "候选台账未挂接同批正式留证")
            require(entry["candidate_frame"] is not None and entry["fsyncs"] >= 1, "候选写证未实际执行")
        total_completed += ledger["completed"]
    return total_completed


def shadow(client):
    initial = client.get("/live")
    require(initial["edition"]["profile"]["mode"] == "bundle", "正式档位应为合批留证")
    expect(client, "/observation/start", 400, {"candidate_mode": "quiet", "budget_kib": 1024})
    expect(client, "/observation/stop", 409, {})
    medium_before = client.get("/medium")

    # 第一轮：开启对照，候选档位 forensic，三路各 36 批 512 样本全部逐笔核对
    started = start_observation(client, 16 * 1024)
    require(started["state"] == "running" and started["candidate_mode"] == "forensic", "对照未能开启")
    expect(client, "/observation/start", 409, {"candidate_mode": "forensic", "budget_kib": 1024})
    run_on = drive(client, PROBES, BATCHES, SIZE, keep_rows=True)
    stopped = expect(client, "/observation/stop", 200, {"mode": "finish"}, timeout=60)
    report_on = client.get(f"/observation?session={stopped['session']}")
    completed_on = check_full_round(report_on, run_on, stopped["session"])
    candidate_frames = report_on["candidate_frames"]
    require(candidate_frames == BATCHES * len(PROBES), "候选帧数与实际接纳批段数不符")
    require(stopped["stop_reason"] == "completed", "正常关闭原因记录有误")

    # 候选介质帧可直接读回，且与同批正式留证语义一致
    tail = client.get(f"/observation/evidence?session={stopped['session']}&limit=16")
    require(len(tail["frames"]) == 16 and tail["last_frame"] == candidate_frames, "候选留证尾读异常")
    official_tail = client.get("/evidence?limit=16")["frames"]
    candidate_by_seq = {(row["probe"], row["sequence"]): row for row in tail["frames"]}
    for official in official_tail:
        candidate = candidate_by_seq[(official["probe"], official["sequence"])]
        require(candidate["digest"] == official["digest"]
                and len(candidate["samples"]) == len(official["samples"]) == SIZE,
                "候选帧与正式留证内容语义不一致")

    # 正式留证、回执与分布只反映实际接纳：正式档位仍为 bundle，帧数只含正式写入
    live = client.get("/live")
    require(live["edition"]["profile"]["mode"] == "bundle"
            and live["observation"]["state"] == "stopped", "对照干扰了正式档位")
    medium_after = client.get("/medium")
    require(medium_after["frames_written"] - medium_before["frames_written"] == candidate_frames,
            "正式留证帧数被对照写入污染")
    for name in PROBES:
        state = client.get(f"/probes/{name}")
        require(state["last"]["sequence"] == BATCHES and state["last"]["samples"] == SIZE
                and state["last"]["evidence_frame"] is not None, "正式回执未反映实际接纳")

    # 第二轮：相同输入关闭观测再跑，正式接单全数成功且 p95 不超过 150 ms
    run_off = drive(client, PROBES, BATCHES, SIZE, keep_rows=True)
    report_idle = client.get("/observation")
    require(report_idle["state"] == "stopped" and report_idle["session"] == stopped["session"],
            "关闭后对照状态未落定")
    require(run_off["status"] == {201: BATCHES * len(PROBES)}, "关闭观测轮正式接单未全数成功")
    require(run_off["p95_ms"] <= 150, f"关闭观测轮 p95 超限: {run_off['p95_ms']} ms")
    for name in PROBES:
        state = client.get(f"/probes/{name}")
        require(state["last"]["sequence"] == BATCHES * 2, f"{name} 两轮正式接纳账面不连续")
    idle_report = client.get(f"/observation?session={stopped['session']}")
    require(idle_report["candidate_frames"] == candidate_frames
            and all(ledger["attempted"] == BATCHES for ledger in idle_report["probes"].values()),
            "关闭观测后仍产生候选写证")
    medium_off = client.get("/medium")
    require(medium_off["frames_written"] == medium_after["frames_written"] + BATCHES * len(PROBES),
            "关闭观测轮正式留证帧数异常")

    # 第三轮：观测中途取消，仍能核对未获得候选结果的范围
    start_observation(client, 16 * 1024)
    with ThreadPoolExecutor(max_workers=4) as pool:
        traffic = pool.submit(drive, client, PROBES, BATCHES, SIZE)
        deadline = monotonic() + 5
        view = None
        while not traffic.done() and monotonic() < deadline:
            view = client.get("/observation")
            attempted = sum(item["attempted"] for item in view["probes"].values())
            # 等正式接纳已进入对照、且候选工作线程队列里确实压着未写证的批段再取消
            if 0 < attempted < BATCHES * len(PROBES) and view["queued"] >= 3:
                break
            sleep(.002)
        require(view is not None and not traffic.done(), "未能在投递期间取得取消窗口")
        cancel_job = pool.submit(expect, client, "/observation/stop", 200, {"mode": "cancel"})
        run_cancel = traffic.result()
        cancel_report = cancel_job.result()
    require(run_cancel["status"] == {201: BATCHES * len(PROBES)}, "取消对照不得影响正式接单")
    require(run_cancel["p95_ms"] <= 150, f"取消轮 p95 超限: {run_cancel['p95_ms']} ms")
    cancel_final = client.get(f"/observation?session={cancel_report['session']}")
    reconciled = 0
    saw_partial = False
    for name in PROBES:
        ledger = cancel_final["probes"].get(name)
        if ledger is None:
            continue
        saw_partial = True
        covered = ledger["completed"] + sum(stop - start + 1 for start, stop in ledger["missing_ranges"])
        require(covered == ledger["attempted"], f"{name} 取消后缺口范围无法完整核对")
        completed_sequences = sorted(row["sequence"] for row in ledger["entries"])
        missing_set = {value for start, stop in ledger["missing_ranges"] for value in range(start, stop + 1)}
        require(not missing_set.intersection(completed_sequences), f"{name} 缺口与完成范围重叠")
        reconciled += ledger["completed"]
    require(saw_partial, "取消时没有任何进入对照的批段")
    require(reconciled < sum(
        ledger["attempted"] for ledger in cancel_final["probes"].values()),
        "取消场景未产生可核对的候选缺口")
    require(cancel_final["stop_reason"] == "operator_cancel", "取消原因记录有误")

    # 第四轮：候选介质满，满后正式接纳继续成功，缺口按原因与范围可核对
    start_observation(client, 64)
    probe_frame_size = None
    run_full = drive(client, PROBES, BATCHES, SIZE)
    full_report = expect(client, "/observation/stop", 200, {"mode": "finish"}, timeout=60)
    require(run_full["status"] == {201: BATCHES * len(PROBES)}, "候选介质满不得影响正式接单")
    require(run_full["p95_ms"] <= 150, f"介质满轮 p95 超限: {run_full['p95_ms']} ms")
    require(full_report["stop_reason"] == "medium_full", "候选介质满原因未记录")
    full_view = client.get(f"/observation?session={full_report['session']}")
    require(0 < full_view["candidate_frames"]
            and full_view["bytes_written"] > full_view["budget_bytes"], "候选预算未生效")
    full_attempted = full_completed = 0
    for name in PROBES:
        ledger = full_view["probes"][name]
        full_attempted += ledger["attempted"]
        full_completed += ledger["completed"]
        covered = ledger["completed"] + sum(stop - start + 1 for start, stop in ledger["missing_ranges"])
        require(covered == ledger["attempted"] == BATCHES, f"{name} 介质满缺口无法完整核对")
        for entry in ledger["entries"]:
            probe_frame_size = entry["frame_bytes"]
            require(entry["samples"] == SIZE, "介质满前完成的对照缺少原始样本量")
    require(full_completed < full_attempted, "候选介质满后仍在产生候选结果")

    # 同一服务进程贯穿全部轮次
    current = client.get("/live")["process"]
    require(current["instance"] == initial["process"]["instance"]
            and current["pid"] == initial["process"]["pid"], "对照轮次切换了服务进程")
    return {
        "process": current,
        "enabled_round": {"accepted": BATCHES * len(PROBES), "candidate_completed": completed_on,
                          "p95_ms": run_on["p95_ms"], "candidate_frames": candidate_frames},
        "disabled_round": {"accepted": BATCHES * len(PROBES), "p95_ms": run_off["p95_ms"]},
        "canceled_round": {"candidate_completed": reconciled,
                           "missing": {name: cancel_final["probes"][name]["missing_ranges"]
                                       for name in cancel_final["probes"]},
                           "p95_ms": run_cancel["p95_ms"]},
        "medium_full_round": {"candidate_completed": full_completed, "attempted": full_attempted,
                              "frame_bytes": probe_frame_size,
                              "missing": {name: full_view["probes"][name]["missing_ranges"]
                                          for name in full_view["probes"]},
                              "p95_ms": run_full["p95_ms"]},
    }


CHECKS = {"intake": intake, "windows": windows, "evidence": evidence,
          "online": online, "pressure": pressure, "workbench": workbench, "shadow": shadow}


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
