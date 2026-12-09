"""在线切换排空演练：两轮真实 HTTP 流程加一笔进程内记账核查。"""

import os
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http import HTTPStatus
from json import loads
from pathlib import Path
from subprocess import PIPE, Popen, TimeoutExpired
from sys import executable
from urllib.request import Request, urlopen

from .admission import Admission
from .batches import Batch, json_bytes
from .bench import drive
from .client import Client
from .demo import batch
from .faults import Rejected
from .profile import Profile

TRAFFIC_PROBES = ("rill-a", "rill-b", "rill-c", "shoal-a", "shoal-b", "shoal-c")
HELD_PROBE = "bench-x"
POLL_S = 0.005
SETTLE_BUDGET_MS = 80
# 服务端固定 32 个并发 HTTP 连接，演练须为观测轮询和被保持连接留出余量。
WAVE_PERMITS = 6


@contextmanager
def serial_wave(client, probes, iterations, size):
    """每个探针一条串行生产者，全局信号量把并发连接压到服务端上限内。"""
    slots = threading.BoundedSemaphore(WAVE_PERMITS)
    failures = []
    statuses = Counter()
    revisions = Counter()

    def producer(probe):
        for ordinal, sequence in enumerate(range(1, iterations + 1)):
            slots.acquire()
            try:
                status, receipt, _ = client.exchange(
                    f"/probes/{probe}/batches", batch(sequence, size, noise=ordinal))
            finally:
                slots.release()
            statuses[status] += 1
            if status == 201:
                revisions[receipt["revision"]] += 1
            else:
                failures.append((probe, sequence, status, receipt))

    with ThreadPoolExecutor(max_workers=len(probes)) as pool:
        futures = [pool.submit(producer, name) for name in probes]
        try:
            yield futures, statuses, revisions, failures
        finally:
            for future in futures:
                future.result(timeout=90)


class Gate:
    def __init__(self, path):
        self.path = Path(path)

    def arm(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("hold")

    def release(self):
        self.path.unlink(missing_ok=True)


def spawn_server(gate):
    temp = tempfile.mkdtemp(prefix="gaugebraid-cutover-")
    env = {**os.environ, "GAUGEBRAID_DRILL_GATE": str(gate.path),
           "GAUGEBRAID_DRILL_PROBE": HELD_PROBE, "GAUGEBRAID_DRILL_TIMEOUT_MS": "45000"}
    server = Popen([executable, "-m", "gaugebraid", "--port", "0", "--data", temp,
                    "--mode", "forensic", "--segment-kib", "64"],
                   stdout=PIPE, text=True, env=env)
    address = server.stdout.readline().strip().removeprefix("脉栅 HTTP ")
    if not address.startswith("127.0.0.1:"):
        raise RuntimeError("接收站未启动")
    return server, Client("http://" + address)


def post_held(client, path, data, timeout=45):
    request = Request(client.origin + "/pulse/v1" + path, data=json_bytes(data),
                      headers={"Content-Type": "application/json"}, method="POST")
    started = time.monotonic()
    with urlopen(request, timeout=timeout) as response:
        return response.status, loads(response.read()), 1000 * (time.monotonic() - started)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_active(client, minimum, deadline_s=15):
    deadline = time.monotonic() + deadline_s
    while time.monotonic() < deadline:
        active = client.get("/live")["active"]
        if len(active) >= minimum:
            return active
        time.sleep(POLL_S)
    raise RuntimeError("未在时限内观察到足够的在途接单")


def find_cutover(client, revision):
    for row in client.get("/live")["cutovers"]:
        if row["revision"] == revision:
            return row
    raise RuntimeError(f"缺少代次 {revision} 的切换排空记录")


def wait_settled_timed(client, revision, deadline_s=15):
    """从调用时刻起以不超过 10 ms 的间隔连续查询，返回首次读到完成的耗时。"""
    start = time.monotonic()
    deadline = start + deadline_s
    while time.monotonic() < deadline:
        view = find_cutover(client, revision)
        if view["state"] == "settled":
            return (time.monotonic() - start) * 1000, view
        time.sleep(POLL_S)
    raise RuntimeError(f"代次 {revision} 的切换未在时限内完成")


def assert_stays_draining(client, revision, hold_s=0.25):
    deadline = time.monotonic() + hold_s
    polls = 0
    while time.monotonic() < deadline:
        require(find_cutover(client, revision)["state"] == "draining",
                f"代次 {revision} 仍有旧接单时提前报告完成")
        polls += 1
        time.sleep(POLL_S)
    return polls


class Observer(threading.Thread):
    """两轮期间持续查询正式聚合、留证与回执，并核对实例标识。"""

    def __init__(self, client):
        super().__init__(daemon=True)
        self.client = client
        self.stop = threading.Event()
        self.failures = []
        self.snapshots = 0
        self.identity = None

    def run(self):
        while not self.stop.is_set():
            try:
                live = self.client.get("/live")
                self.client.get("/medium")
                self.client.get("/evidence?limit=4")
                self.client.get(f"/probes/{TRAFFIC_PROBES[0]}")
                token = (live["process"]["instance"], live["process"]["pid"])
                if self.identity is None:
                    self.identity = token
                elif token != self.identity:
                    self.failures.append(f"实例标识变化: {self.identity} -> {token}")
                self.snapshots += 1
            except Exception as error:  # 演练期间任何一次正式查询失败都要暴露
                self.failures.append(repr(error))
            self.stop.wait(POLL_S)

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.join(timeout=5)
        require(not self.failures, f"在线期间正式查询失败: {self.failures[:3]}")
        require(self.snapshots >= 20, f"在线观测样本不足: {self.snapshots}")
        require(self.identity is not None, "未采集到进程标识")
        return False


def round_quiet(client, gate, base_revision):
    """第一轮：forensic 持续采集中发布 quiet，核对最终帧边界与 80 ms 完成时限。"""
    quiet_revision = base_revision + 1
    medium_start = client.get("/medium")

    gate.arm()
    with ThreadPoolExecutor(max_workers=1) as pool:
        held = pool.submit(post_held, client, f"/probes/{HELD_PROBE}/batches", batch(1, 512))
        wait_active(client, 1)
        with serial_wave(client, TRAFFIC_PROBES, 100, 512) as (futures, statuses, revisions, failures):
            seen = wait_active(client, 3)
            require(all(row["revision"] == base_revision for row in seen),
                    "发布 quiet 前观察到的在途接单须全部属于 forensic 代次")
            status, edition, _ = client.tune("quiet", 12)
            require(status == 200 and edition["revision"] == quiet_revision, "quiet 发布失败")
            cut = find_cutover(client, quiet_revision)
            require(cut["state"] == "draining" and cut["remaining"] >= 3
                    and cut["old_inflight"] >= 3 and cut["from_mode"] == "forensic"
                    and cut["mode"] == "quiet", "切换记录未捕获实际在途的旧接单")
        require(dict(statuses) == {201: 600}, f"六路 100 批存在非接纳结果: {dict(statuses)} {failures[:3]}")
        require(sum(statuses.values()) == 600, "六路各 100 批的接单数量不符")
        require(set(revisions) == {base_revision, quiet_revision}, "新旧代次都应实际接单")

        polls_before = assert_stays_draining(client, quiet_revision)
        draining_medium = client.get("/medium")
        time.sleep(0.05)
        require(client.get("/medium")["frames_written"] == draining_medium["frames_written"],
                "旧接单未完成时 quiet 代次不应再出现留证帧")

        gate.release()
        held_status, held_receipt, held_ms = held.result(timeout=20)
        elapsed_ms, settled = wait_settled_timed(client, quiet_revision)
        require(held_status == 201 and held_receipt["revision"] == base_revision
                and held_receipt["samples"] == 512 and held_receipt["evidence_frame"] is not None,
                "最后一笔旧接单的终态回执不符合原 forensic 策略")
        require(elapsed_ms <= SETTLE_BUDGET_MS,
                f"最后旧回执到首次完成用时 {elapsed_ms:.1f} ms 超过 80 ms")
        require(settled["state"] == "settled" and settled["remaining"] == 0
                and settled["failed"] == 0 and settled["finished"] == settled["old_inflight"],
                "旧接单未按原策略全部完成")
        boundary = held_receipt["evidence_frame"]
        require(settled["last_old_frame"] == boundary, "切换记录的最终帧边界与最后回执不一致")

        medium_after = client.get("/medium")
        require(medium_after["frames_written"] == draining_medium["frames_written"] + 1
                and medium_after["frames_written"] == boundary, "最终帧边界与介质累计帧号不一致")
        tail = client.get("/evidence?limit=16")["frames"]
        final_frame = tail[-1]
        require(final_frame["frame"] == boundary and final_frame["revision"] == base_revision
                and final_frame["probe"] == HELD_PROBE and final_frame["sequence"] == 1
                and len(final_frame["samples"]) == 512, "留证尾部最终帧与边界回执无法核对")
        require(all(row["frame"] <= boundary for row in tail), "边界之后仍出现旧档位留证帧")

        probe_view = client.get(f"/probes/{HELD_PROBE}")
        require(probe_view["last"] == held_receipt, "探针回执与终态回执不一致")
        replay_status, replay, _ = client.exchange(
            f"/probes/{HELD_PROBE}/batches", batch(1, 512))
        require(replay_status == 200 and replay["replayed"] and replay == {
            **held_receipt, "replayed": True}, "原内容重投未复用原回执")
        require(client.get("/medium")["frames_written"] == medium_after["frames_written"],
                "重投不应再写留证帧")

        quiet_status, quiet_receipt, _ = client.exchange(
            "/probes/bench-y/batches", batch(1, 512))
        require(quiet_status == 201 and quiet_receipt["revision"] == quiet_revision
                and quiet_receipt["evidence_frame"] is None, "quiet 新批次未正常入账或误写留证")
        require(client.get("/medium")["frames_written"] == medium_after["frames_written"],
                "quiet 代次不得产生留证帧")

    return {"base_revision": base_revision, "quiet_revision": quiet_revision,
            "old_inflight": settled["old_inflight"], "polls_while_draining": polls_before,
            "settle_ms": round(elapsed_ms, 2), "last_old_frame": boundary,
            "held_request_ms": round(held_ms, 2),
            "frames_written": medium_after["frames_written"] - medium_start["frames_written"],
            "new_edition_receipts": revisions[quiet_revision],
            "old_edition_receipts": revisions[base_revision]}


def round_restore_control(client, gate, base_revision):
    """第二轮：保留一笔旧接单做对照，再原地复原，验证完成条件不混算。"""
    bundle_revision = base_revision + 2
    forensic_revision = base_revision + 3
    restore_revision = base_revision + 4

    gate.arm()
    with ThreadPoolExecutor(max_workers=1) as pool:
        held = pool.submit(post_held, client, f"/probes/{HELD_PROBE}/batches", batch(2, 512))
        wait_active(client, 1)
        status, bundle, _ = client.tune("bundle", 12)
        require(status == 200 and bundle["revision"] == bundle_revision
                and bundle["profile"]["mode"] == "bundle", "bundle 发布失败")
        bundle_cut = find_cutover(client, bundle_revision)
        require(bundle_cut["remaining"] == 1 and bundle_cut["old_inflight"] == 1
                and bundle_cut["last_old_frame"] is None, "对照轮切换记账有误")

        wave1 = drive(client, TRAFFIC_PROBES, 100, 512)
        require(wave1["status"] == {201: 600}, "对照轮新代次接单异常")
        require(set(wave1["revisions"]) == {bundle_revision}, "新档位接单须归属 bundle 代次")
        polls = assert_stays_draining(client, bundle_revision)
        require(find_cutover(client, bundle_revision)["last_old_frame"] is None,
                "quiet 旧接单不可能写出留证帧，边界须保持为空")

        status, forensic, _ = client.tune("forensic", 12)
        require(status == 200 and forensic["revision"] == forensic_revision, "forensic 再发布失败")
        zero_cut = find_cutover(client, forensic_revision)
        require(zero_cut["state"] == "settled" and zero_cut["remaining"] == 0
                and zero_cut["old_inflight"] == 0, "无旧接单的切换应立即确定")
        require(find_cutover(client, bundle_revision)["state"] == "draining",
                "新代次接单不得提前完成上一笔切换")

        status, restored, _ = client.exchange(
            "/restore", {"expected": forensic_revision})
        require(status == 200 and restored["revision"] == restore_revision
                and restored["action"] == "restore"
                and restored["profile"]["mode"] == "bundle", "原地复原未以新代次启用旧配置")
        restore_cut = find_cutover(client, restore_revision)
        require(restore_cut["state"] == "settled" and restore_cut["from_mode"] == "forensic",
                "复原切换记账有误")

        medium_before_wave2 = client.get("/medium")
        wave2 = drive(client, TRAFFIC_PROBES, 100, 512)
        require(wave2["status"] == {201: 600}
                and set(wave2["revisions"]) == {restore_revision}, "复原后新档位写证接单异常")
        medium_after_wave2 = client.get("/medium")
        require(medium_after_wave2["frames_written"] > medium_before_wave2["frames_written"],
                "复原后的 bundle 档位应当继续写证")
        require(find_cutover(client, bundle_revision)["state"] == "draining"
                and find_cutover(client, bundle_revision)["remaining"] == 1,
                "复原后的新档位写证被混算进上一次切换的完成条件")

        gate.release()
        held_status, held_receipt, held_ms = held.result(timeout=20)
        elapsed_ms, settled = wait_settled_timed(client, bundle_revision)
        require(held_status == 201 and held_receipt["revision"] == base_revision + 1
                and held_receipt["evidence_frame"] is None,
                "保留的 quiet 旧接单终态回执有误")
        require(elapsed_ms <= SETTLE_BUDGET_MS,
                f"对照轮最后旧回执到首次完成用时 {elapsed_ms:.1f} ms 超过 80 ms")
        require(settled["state"] == "settled" and settled["finished"] == 1
                and settled["failed"] == 0 and settled["last_old_frame"] is None,
                "对照轮切换完成条件与复原写证发生混算")
        require(client.get("/medium")["frames_written"] == medium_after_wave2["frames_written"],
                "最后一笔 quiet 旧接单完成后不应再追加留证帧")

    tail_frames = client.get("/evidence?limit=16")["frames"]
    require(all(row["revision"] != base_revision + 1 for row in tail_frames),
            "quiet 代次不得在留证尾部留下帧")
    return {"bundle_revision": bundle_revision, "forensic_revision": forensic_revision,
            "restore_revision": restore_revision, "polls_while_draining": polls,
            "settle_ms": round(elapsed_ms, 2), "held_request_ms": round(held_ms, 2),
            "wave1": wave1, "wave2": wave2}


def check_fault_accounting():
    """进程内核查：旧接单明确失败也要让切换确定，帧边界只认真实写入的帧。"""
    station = Admission(Profile(mode="forensic"))
    b1 = Batch.decode(batch(1, 512))
    b2 = Batch.decode(batch(2, 512))
    b3 = Batch.decode(batch(3, 512))
    try:
        with station.take(HELD_PROBE, b1) as t1:
            station.adjust(1, Profile(mode="quiet"))
            cut = station.inspect()["cutovers"][0]
            require(cut["remaining"] == 1 and cut["state"] == "draining", "失败前切换应在排空中")
            try:
                with station.take(HELD_PROBE, b2):
                    raise RuntimeError("模拟 quiet 代次内的接单失败")
            except RuntimeError:
                pass
            require(station.inspect()["cutovers"][0]["remaining"] == 1,
                    "新代次的失败不应计入旧切换")
            raise Rejected(HTTPStatus.SERVICE_UNAVAILABLE, "evidence_io", "未能写入原始留证")
    except Rejected as error:
        require(error.code == "evidence_io", "旧接单应给出明确的留证失败结果")
    cut = station.inspect()["cutovers"][0]
    require(cut["state"] == "settled" and cut["failed"] == 1 and cut["finished"] == 0
            and cut["last_old_frame"] is None and cut["remaining"] == 0,
            "旧接单失败后切换未给出明确的确定结果")

    with station.take(HELD_PROBE, b3) as t3:
        station.adjust(2, Profile(mode="forensic"))
        t3.evidence_frame = 42
    cut = station.inspect()["cutovers"][0]
    require(cut["state"] == "settled" and cut["finished"] == 1
            and cut["last_old_frame"] == 42, "真实写入帧未成为最终帧边界")

    before = len(station.inspect()["cutovers"])
    station.adjust(3, Profile(mode="forensic"))
    require(len(station.inspect()["cutovers"]) == before, "相同配置重投不应生成切换记录")
    station.adjust(3, Profile(mode="bundle"))
    zero = station.inspect()["cutovers"][0]
    require(zero["state"] == "settled" and zero["old_inflight"] == 0
            and zero["last_old_frame"] is None, "无旧接单的切换应立即确定")
    return {"settled_with_failure": True, "frame_boundary_tracked": 42,
            "outcomes": station.inspect()["outcomes"]}


def run_cutover_check():
    gate = Gate(Path(tempfile.mkdtemp(prefix="gaugebraid-gate-")) / "hold")
    server, client = spawn_server(gate)
    try:
        initial = client.get("/live")["process"]
        status, edition, _ = client.tune("forensic", 12)
        require(status == 200, "演练前置策略发布失败")
        base_revision = edition["revision"]
        with Observer(client) as observer:
            first = round_quiet(client, gate, base_revision)
            second = round_restore_control(client, gate, base_revision)
            final = client.get("/live")["process"]
        require((final["instance"], final["pid"]) == observer.identity
                and observer.identity == (initial["instance"], initial["pid"]),
                "两轮之间进程实例标识发生变化")
        require(final["linux"]["available"], "Linux 进程计数不可用")
        fault = check_fault_accounting()
        return {"instance": initial["instance"], "pid": initial["pid"],
                "start_ticks": final["linux"]["start_ticks"],
                "observation_snapshots": observer.snapshots,
                "round_quiet": first, "round_restore_control": second,
                "fault_accounting": fault}
    finally:
        gate.release()
        server.terminate()
        try:
            server.wait(timeout=5)
        except TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
