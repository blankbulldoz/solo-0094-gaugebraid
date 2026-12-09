"""可复测的批段放大长尾实验台。

实验台只通过公开 HTTP 入口驱动同一套接收站，覆盖四类独立事实：

* 客户端事实：从发出请求到读完回执的毫秒耗时、HTTP 状态、接纳代次；
* 业务事实：批段内每条样本的 micros（被测块设备操作时延），与接单档位无关；
* 服务事实：/live 的进程身份、在途票据、Linux 计数；
* 介质事实：/medium 的帧数字节、留证同步次数与 /evidence 的原始帧。

所有样本由 gaugebraid.demo.batch 的固定公式生成；8 样本负载直接取对应
512 样本批段的前 8 条，因此 8/512 两组输入严格同源。
"""

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from .client import Client
from .demo import batch as make_batch
from .frames import encode_frame
from .segment import SYNC_STRIDE

PROBES = ("rill-a", "rill-b", "rill-c")
BATCHES = 36
SIZES = (8, 512)
MODES = ("bundle", "forensic")
P95_GOAL_MS = 60.0
DEFAULT_SEGMENT_KIB = 128
INITIAL_INFLIGHT = 6
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_ROOT = REPO_ROOT / ".gaugebraid-data" / "latency-lab"
DEFAULT_REPORT_DIR = REPO_ROOT / "reports" / "latency"


def percentile(sorted_values, pct):
    """最近秩百分位，与 bench.drive 的 p95 口径一致。"""
    if not sorted_values:
        return None
    return round(sorted_values[min(ceil(len(sorted_values) * pct) - 1, len(sorted_values) - 1)], 3)


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


def fixed_payloads(size, total_batches=BATCHES):
    """生成每个探针固定批段负载，键为 (probe, sequence)，默认 36 批。"""
    payloads = {}
    for ordinal, probe in enumerate(PROBES):
        noise = ordinal
        for sequence in range(1, total_batches + 1):
            payloads[(probe, sequence)] = make_batch(sequence, size, noise=noise)
    return payloads


def eight_from_512(payloads_512):
    """8 样本负载复用各 512 样本批段的前 8 条，保持序号与噪声不变。"""
    return {key: {"sequence": value["sequence"], "samples": value["samples"][:8]}
            for key, value in payloads_512.items()}


def expected_syncs(frame_bytes, mode):
    """按 segment.append_frame 的实际步长推算一帧的 fsync 次数。"""
    if mode == "quiet":
        return 0
    stride = SYNC_STRIDE if mode == "forensic" else frame_bytes
    return ceil(frame_bytes / stride)


class LabServer:
    """在独立临时目录内启动同版本接收站，结束即回收。"""

    def __init__(self, data_root, mode, segment_kib=DEFAULT_SEGMENT_KIB):
        self.data_root = Path(data_root)
        self.data_root.mkdir(parents=True, exist_ok=True)
        self.temp = TemporaryDirectory(prefix=f"cell-{mode}-", dir=self.data_root)
        self.dir = Path(self.temp.name)
        self.mode = mode
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "gaugebraid", "--port", "0", "--mode", mode,
             "--data", str(self.dir), "--segment-kib", str(segment_kib)],
            cwd=REPO_ROOT, stdout=subprocess.PIPE, text=True)
        line = self.proc.stdout.readline().strip()
        marker = "脉栅 HTTP "
        if not line.startswith(marker):
            self.stop()
            raise RuntimeError(f"接收站未启动: {line}")
        self.origin = "http://" + line.removeprefix(marker)
        self.client = Client(self.origin)

    @property
    def docket(self):
        children = [path for path in self.dir.iterdir() if path.is_dir()]
        return children[0] if children else self.dir

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.temp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.stop()


def drive_phase(client, payloads, size):
    """三个探针各发 36 批，栅栏同时起步，逐请求记录状态、回执与耗时。"""
    ready = Barrier(len(PROBES))
    per_probe = {}

    def producer(probe):
        last = client.get(f"/probes/{probe}")["last"]
        first = last["sequence"] + 1 if last else 1
        ready.wait(timeout=10)
        rows = []
        for sequence in range(first, first + BATCHES):
            payload = payloads[(probe, sequence)]
            status, receipt, duration_ms = client.exchange(f"/probes/{probe}/batches", payload)
            rows.append({"probe": probe, "sequence": sequence, "status": status,
                         "duration_ms": round(duration_ms, 3),
                         "revision": receipt.get("revision"),
                         "evidence_frame": receipt.get("evidence_frame"),
                         "replayed": receipt.get("replayed", False),
                         "receipt_samples": receipt.get("samples"),
                         "micros": [sample["micros"] for sample in payload["samples"]],
                         "sample_digest": digest(payload["samples"]),
                         "request_bytes": len(json.dumps(payload, separators=(",", ":")).encode())})
        per_probe[probe] = rows
        return rows

    with ThreadPoolExecutor(max_workers=len(PROBES)) as pool:
        list(pool.map(producer, PROBES))
    rows = [row for probe in PROBES for row in per_probe[probe]]
    durations = sorted(row["duration_ms"] for row in rows)
    accepted = [row for row in rows if row["status"] == 201]
    status_counts = Counter(str(row["status"]) for row in rows)
    return {
        "rows": rows,
        "status": dict(status_counts),
        "p50_ms": percentile(durations, .50),
        "p90_ms": percentile(durations, .90),
        "p95_ms": percentile(durations, .95),
        "p99_ms": percentile(durations, .99),
        "worst_ms": round(max(durations), 3),
        "accepted": len(accepted),
        "accepted_samples": sum(row["receipt_samples"] or 0 for row in accepted),
        "revisions": sorted({row["revision"] for row in accepted}),
        "payload_size": size,
    }


def summarize_rows(phase):
    """只保留汇总与逐请求观测，micros 明细另存，保持报告可读。"""
    return {key: value for key, value in phase.items() if key != "rows"} | {
        "rows": [{key: row[key] for key in
                  ("probe", "sequence", "status", "duration_ms", "revision",
                   "evidence_frame", "replayed", "receipt_samples", "request_bytes")}
                 for row in phase["rows"]]}


def sample_manifest(payloads, size):
    """固定样本序列的可复核留痕：公式参数 + 每批 micros 摘要 + 整体摘要。"""
    sequences = sorted({key[1] for key in payloads})
    entries = []
    for probe in PROBES:
        for sequence in sequences:
            samples = payloads[(probe, sequence)]["samples"]
            micros = [row["micros"] for row in samples]
            entries.append({"probe": probe, "sequence": sequence,
                            "count": len(samples),
                            "micros_head8": micros[:8],
                            "micros_min": min(micros), "micros_max": max(micros),
                            "micros_total": sum(micros),
                            "sample_digest": digest(samples)})
    return {"generator": "gaugebraid.demo.batch(sequence, count, tick=0, noise=probe_ordinal)",
            "probes": list(PROBES), "batch_count": len(sequences),
            "sequences": [sequences[0], sequences[-1]], "count": size,
            "head8_reuses_512_prefix": size == 8,
            "overall_digest": digest([entry["sample_digest"] for entry in entries]),
            "entries": entries}


def volume_facts(path):
    target = Path(path)
    target.mkdir(parents=True, exist_ok=True)
    stats = os.statvfs(target)
    magic = getattr(stats, "f_fsid", None)
    return {"path": str(target), "fs_id": int(magic) if magic is not None else None,
            "block_bytes": stats.f_frsize,
            "total_bytes": stats.f_blocks * stats.f_frsize,
            "available_bytes": stats.f_bavail * stats.f_frsize,
            "hostname": platform.node(), "kernel": platform.release()}


def histogram_fingerprint(client):
    """所有探针拍窗直方的稳定指纹，用于同输入跨档位逐桶比对。"""
    fingerprint = {}
    for probe in PROBES:
        state = client.get(f"/probes/{probe}")
        windows = [{
            "start": row["start"], "end": row["end"], "sealed": row["sealed"],
            "operations": {
                op: {"samples": dist["samples"], "total_us": dist["total_us"],
                     "min_us": dist["min_us"], "max_us": dist["max_us"],
                     "counts": dist["counts"]}
                for op, dist in row["operations"].items()}}
            for row in state["windows"]]
        fingerprint[probe] = {"frontier": state["frontier"],
                              "earliest_retained": state["earliest_retained"],
                              "windows": windows}
    return fingerprint


def evidence_content(tail):
    """帧号在并发下按到达顺序分配，跨实例按 (探针, 序号) 对齐帧的业务内容。

    frame_digest 含帧号本身，属于调度顺序事实，不参与同输入语义对照；
    帧号连续性与末帧号另由 last_frame/frames_written 核对。
    """
    return {(row["probe"], row["sequence"]):
            {"revision": row["revision"], "digest": row["digest"],
             "samples": row["samples"]}
            for row in tail["frames"]}


def evidence_tail(client, limit=16):
    tail = client.get(f"/evidence?limit={limit}")
    return {"last_frame": tail["last_frame"],
            "frames": [{"frame": row["frame"], "probe": row["probe"],
                        "sequence": row["sequence"], "revision": row["revision"],
                        "digest": row["digest"], "samples": len(row["samples"]),
                        "frame_digest": digest(row)} for row in tail["frames"]]}


def frame_size_table(payloads_512):
    """预先量出两种帧长，给出各档位每帧应有的 fsync 次数。"""
    from .batches import Batch

    table = {}
    for size, payloads in ((512, payloads_512), (8, eight_from_512(payloads_512))):
        first = payloads[("rill-a", 1)]
        batch = Batch.decode(first)
        frame_bytes = len(encode_frame(1, "rill-a", batch, 1))
        table[size] = {"frame_bytes": frame_bytes,
                       "bundle_syncs_per_frame": expected_syncs(frame_bytes, "bundle"),
                       "forensic_syncs_per_frame": expected_syncs(frame_bytes, "forensic")}
    return table


def run_cell(server, payloads, size):
    """一个独立实例上的完整单元：驱动 + 前后进程/介质快照 + 直方与留证指纹。"""
    client = server.client
    process_before = client.get("/live")["process"]
    medium_before = client.get("/medium")
    phase = drive_phase(client, payloads, size)
    live_after = client.get("/live")
    medium_after = client.get("/medium")
    return {"mode": server.mode, "size": size,
            "docket": str(server.docket),
            "phase": summarize_rows(phase),
            "process_before": process_before,
            "process_after": live_after["process"],
            "outcomes": live_after["outcomes"],
            "medium_before": medium_before,
            "medium_after": medium_after,
            "sync_calls_observed": medium_after["sync_calls"] - medium_before["sync_calls"],
            "histogram": histogram_fingerprint(client),
            "evidence": evidence_tail(client)}


def assert_equal(actual, expected, message):
    if actual != expected:
        raise AssertionError(f"{message}: 期望 {expected!r}，实际 {actual!r}")


def cross_check_cells(cells, size):
    """同输入下 bundle/forensic 必须产出同语义结果，差异只能落在客户端耗时与同步次数。"""
    checks = []

    def record(name, ok, detail):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok:
            raise AssertionError(f"对照失败: {name} -> {detail}")

    by_mode = {cell["mode"]: cell for cell in cells}
    for mode, cell in by_mode.items():
        phase = cell["phase"]
        record(f"{mode}/{size}: 全部 108 单 201",
               phase["status"] == {"201": len(PROBES) * BATCHES}
               and phase["accepted"] == len(PROBES) * BATCHES,
               {"accepted": phase["accepted"], "status": phase["status"]})
        record(f"{mode}/{size}: 实收样本总数",
               phase["accepted_samples"] == len(PROBES) * BATCHES * size,
               phase["accepted_samples"])
        record(f"{mode}/{size}: 全部归属启动代次 1",
               phase["revisions"] == [1], phase["revisions"])
        record(f"{mode}/{size}: 进程身份未变",
               cell["process_before"]["instance"] == cell["process_after"]["instance"]
               and cell["process_before"]["pid"] == cell["process_after"]["pid"],
               {"pid": cell["process_after"]["pid"]})

    bundle, forensic = by_mode["bundle"], by_mode["forensic"]
    record(f"{size}: 两档直方分布逐桶一致",
           bundle["histogram"] == forensic["histogram"], "histogram fingerprints")
    # 轮转只保留最近两片，并发下各实例保留的 (探针,序号) 集合可能不同：
    # 帧数/末帧号必须一致；交集键的业务内容必须逐字段一致；集合差异只记录、不判失败。
    content_bundle = evidence_content(bundle["evidence"])
    content_forensic = evidence_content(forensic["evidence"])
    shared = set(content_bundle) & set(content_forensic)
    record(f"{size}: 两档保留帧数与末帧号一致（轮转规则相同）",
           len(bundle["evidence"]["frames"]) == len(forensic["evidence"]["frames"])
           and bundle["evidence"]["last_frame"] == forensic["evidence"]["last_frame"],
           {"frames": len(bundle["evidence"]["frames"]),
            "last_frame": bundle["evidence"]["last_frame"],
            "retention_diff": {
                "only_bundle": sorted(set(content_bundle) - set(content_forensic))[:4],
                "only_forensic": sorted(set(content_forensic) - set(content_bundle))[:4]}})
    record(f"{size}: 共同保留帧的业务内容逐字段一致",
           all(content_bundle[key] == content_forensic[key] for key in shared)
           and len(shared) > 0,
           {"shared_keys": len(shared)})
    record(f"{size}: 两档写入字节一致",
           bundle["medium_after"]["bytes_written"] == forensic["medium_after"]["bytes_written"],
           {"bundle": bundle["medium_after"]["bytes_written"],
            "forensic": forensic["medium_after"]["bytes_written"]})
    return checks


def run_matrix(data_root, report_dir):
    payloads_512 = fixed_payloads(512)
    payloads_8 = eight_from_512(payloads_512)
    volume = volume_facts(data_root)
    table = frame_size_table(payloads_512)
    cells = []
    for size in SIZES:
        payloads = payloads_512 if size == 512 else payloads_8
        for mode in MODES:
            with LabServer(data_root, mode) as server:
                cell = run_cell(server, payloads, size)
            cells.append(cell)

    checks = []
    for size in SIZES:
        checks.extend(cross_check_cells([cell for cell in cells if cell["size"] == size], size))
    # 介质同步次数必须与帧长/步长的推算一致，这是档位差异的服务端直接证据。
    for cell in cells:
        size = cell["size"]
        expected = len(PROBES) * BATCHES * table[size][f"{cell['mode']}_syncs_per_frame"]
        ok = cell["sync_calls_observed"] == expected
        checks.append({"name": f"{cell['mode']}/{size}: 同步次数与帧步长推算一致",
                       "ok": ok, "detail": {"expected": expected,
                                            "observed": cell["sync_calls_observed"]}})
        if not ok:
            raise AssertionError("同步次数核对失败")

    report = {"volume": volume, "frame_table": table, "cells": cells, "checks": checks,
              "samples_512": sample_manifest(payloads_512, 512),
              "samples_8": sample_manifest(payloads_8, 8)}
    path = Path(report_dir) / "matrix.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report, path


def publish(client, mode, expected, inflight=INITIAL_INFLIGHT, size=512):
    status, body, _ = client.exchange(
        "/publish", {"expected": expected,
                     "profile": {"mode": mode, "max_inflight": inflight,
                                 "max_samples": size}})
    if status != 200:
        raise RuntimeError(f"发布 {mode} 失败: {status} {body}")
    return body


def run_treatment(data_root, report_dir):
    """512 样本工况：同进程 forensic -> bundle 热处置，不重启、不丢在途语义。"""
    payloads = fixed_payloads(512, total_batches=2 * BATCHES)
    with LabServer(data_root, "forensic") as server:
        client = server.client
        identity_start = client.get("/live")["process"]
        medium_0 = client.get("/medium")
        before = run_cell_phase(server, payloads, 512, label="before")

        # 处置前已接纳批段的原代次回执必须仍可精确重放（在两片轮转覆盖之前完成）。
        replay_before = replay_last_batch(client, payloads)

        edition = publish(client, "bundle", expected=1)
        assert_equal(edition["revision"], 2, "热处置代次")
        identity_mid = client.get("/live")["process"]
        assert_equal(identity_mid["instance"], identity_start["instance"], "热处置后进程实例")
        assert_equal(identity_mid["pid"], identity_start["pid"], "热处置后 PID")

        after = run_cell_phase(server, payloads, 512, label="after", expected_revision=2)
        replay_after = replay_last_batch(client, payloads)
        live = client.get("/live")
        medium_end = client.get("/medium")
        evidence = evidence_tail(client)
        histogram = histogram_fingerprint(client)
        docket = str(server.docket)

    goal_ok = after["phase"]["p95_ms"] <= P95_GOAL_MS
    report = {
        "goal_ms": P95_GOAL_MS, "goal_met": goal_ok,
        "volume": volume_facts(data_root),
        "docket": docket,
        "process_identity": {"start": identity_start, "at_cutover": identity_mid,
                             "end": live["process"],
                             "same_instance": identity_start["instance"] == live["process"]["instance"],
                             "same_pid": identity_start["pid"] == live["process"]["pid"]},
        "edition_history": live["history"],
        "medium": {"start": medium_0, "end": medium_end},
        "before": before, "after": after,
        "replay_before_treatment": replay_before,
        "replay_after_treatment": replay_after,
        "histogram_after": histogram, "evidence_tail_after": evidence,
        "samples_512": sample_manifest(payloads, 512),
        "checks": treatment_checks(before, after, replay_before, replay_after,
                                   identity_start, live, medium_0, medium_end, goal_ok)}
    path = Path(report_dir) / "treatment-512.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report, path


def run_cell_phase(server, payloads, size, label, expected_revision=1):
    client = server.client
    process_before = client.get("/live")["process"]
    medium_before = client.get("/medium")
    phase = drive_phase(client, payloads, size)
    live = client.get("/live")
    medium_after = client.get("/medium")
    return {"label": label, "phase": summarize_rows(phase),
            "expected_revision": expected_revision,
            "process_before": process_before, "process_after": live["process"],
            "medium_before": medium_before, "medium_after": medium_after,
            "sync_calls_observed": medium_after["sync_calls"] - medium_before["sync_calls"]}


def replay_last_batch(client, payloads):
    """重放每个探针最近一次已确认批段，必须返回 200 与原回执（原代次、原帧号）。"""
    results = []
    for probe in PROBES:
        state = client.get(f"/probes/{probe}")
        last = state["last"]
        payload = payloads[(probe, last["sequence"])]
        status, receipt, duration_ms = client.exchange(f"/probes/{probe}/batches", payload)
        # 回执 digest 是服务端对样本数组的 SHA-256（Batch.decode 口径），
        # 重放必须逐字节返回同一 digest，不能用客户端本地序列化摘要替代。
        results.append({"probe": probe, "status": status, "duration_ms": round(duration_ms, 3),
                        "replayed": receipt.get("replayed"),
                        "revision": receipt.get("revision"),
                        "evidence_frame": receipt.get("evidence_frame"),
                        "digest": receipt.get("digest"),
                        "digest_matches_original": receipt.get("digest") == last["digest"],
                        "same_revision_as_original": receipt.get("revision") == last["revision"],
                        "same_frame_as_original": receipt.get("evidence_frame") == last["evidence_frame"]})
    return results


def treatment_checks(before, after, replay_before, replay_after,
                     identity_start, live, medium_0, medium_end, goal_ok):
    checks = []

    def record(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok:
            raise AssertionError(f"处置核对失败: {name} -> {detail}")

    for stage in (before, after):
        phase = stage["phase"]
        record(f"{stage['label']}: 108 单全部接纳", phase["accepted"] == 108, phase["accepted"])
        record(f"{stage['label']}: 实收 55296 样本",
               phase["accepted_samples"] == 108 * 512, phase["accepted_samples"])
        record(f"{stage['label']}: 代次固定为 {stage['expected_revision']}",
               phase["revisions"] == [stage["expected_revision"]], phase["revisions"])
        record(f"{stage['label']}: 无 429/拒绝",
               phase["status"] == {"201": len(PROBES) * BATCHES}, phase["status"])
    record("处置后 p95 <= 60 ms", goal_ok,
           {"before_p95": before["phase"]["p95_ms"], "after_p95": after["phase"]["p95_ms"]})
    record("处置前后同进程同 PID",
           identity_start["instance"] == live["process"]["instance"]
           and identity_start["pid"] == live["process"]["pid"],
           {"pid": live["process"]["pid"]})
    record("处置前批段重放返回原代次原帧",
           all(row["status"] == 200 and row["replayed"] and row["digest_matches_original"]
               and row["same_revision_as_original"] and row["same_frame_as_original"]
               for row in replay_before), replay_before)
    record("处置后批段重放同样幂等",
           all(row["status"] == 200 and row["replayed"] and row["digest_matches_original"]
               for row in replay_after), replay_after)
    record("留证全程可写且帧数累计 216",
           medium_end["writable"] and medium_end["frames_written"] - medium_0["frames_written"] == 216,
           {"frames": medium_end["frames_written"]})
    record("处置后同步次数显著下降",
           after["sync_calls_observed"] < before["sync_calls_observed"],
           {"before": before["sync_calls_observed"], "after": after["sync_calls_observed"]})
    return checks


def run_small_probe(data_root, report_dir):
    """8 样本工况：同进程两档切换，验证收益是否成立（帧 < 512B 时每帧都只同步一次）。"""
    # 两个 36 批阶段序号连续，需要 1..72 的固定负载；8 样本仍取自 512 负载前 8 条。
    payloads = eight_from_512(fixed_payloads(512, total_batches=2 * BATCHES))
    with LabServer(data_root, "forensic") as server:
        client = server.client
        first = run_cell_phase(server, payloads, 8, label="forensic-8")
        publish(client, "bundle", expected=1)
        second = run_cell_phase(server, payloads, 8, label="bundle-8", expected_revision=2)
        identity = client.get("/live")["process"]
        medium = client.get("/medium")
        histogram = histogram_fingerprint(client)
    delta = round(second["phase"]["p95_ms"] - first["phase"]["p95_ms"], 3)
    report = {"volume": volume_facts(data_root),
              "forensic_8": first, "bundle_8": second,
              "p95_delta_ms": delta,
              "same_sync_calls": first["sync_calls_observed"] == second["sync_calls_observed"],
              "process_identity": identity, "medium": medium,
              "histogram_after": histogram,
              "samples_8": sample_manifest(payloads, 8)}
    path = Path(report_dir) / "small-batch-8.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report, path


def verify_report(report_dir):
    """用报告里固化的负载公式与断言重新驱动一轮，核对可复现性（耗时只做软核对）。"""
    report_dir = Path(report_dir)
    treatment = json.loads((report_dir / "treatment-512.json").read_text(encoding="utf-8"))
    payloads = fixed_payloads(512, total_batches=2 * BATCHES)
    manifest = treatment["samples_512"]
    assert_equal(manifest["overall_digest"],
                 sample_manifest(payloads, 512)["overall_digest"], "固定样本序列摘要")
    with LabServer(DEFAULT_DATA_ROOT, "forensic") as server:
        before = run_cell_phase(server, payloads, 512, "verify-before")
        publish(server.client, "bundle", expected=1)
        after = run_cell_phase(server, payloads, 512, "verify-after", expected_revision=2)
        replay = replay_last_batch(server.client, payloads)
    assert_equal(before["phase"]["accepted"], 108, "复测接单总数")
    assert_equal(after["phase"]["accepted"], 108, "复测接单总数")
    assert_equal(after["phase"]["accepted_samples"], 108 * 512, "复测实收样本")
    if after["phase"]["p95_ms"] > P95_GOAL_MS:
        raise AssertionError(f"复测 p95 超标: {after['phase']['p95_ms']}")
    if not all(row["replayed"] and row["same_revision_as_original"] for row in replay):
        raise AssertionError("复测重放失效")
    return {"reverified": True,
            "recorded_p95": {"before": treatment["before"]["phase"]["p95_ms"],
                             "after": treatment["after"]["phase"]["p95_ms"]},
            "fresh_p95": {"before": before["phase"]["p95_ms"],
                          "after": after["phase"]["p95_ms"]},
            "goal_ms": P95_GOAL_MS}


def print_summary(name, report):
    if name == "matrix":
        print("档位矩阵（p95 ms / 同步次数 / 字节）:")
        for cell in report["cells"]:
            phase = cell["phase"]
            print(f"  {cell['mode']:8s} size={cell['size']:3d}  "
                  f"p50={phase['p50_ms']:8.3f} p95={phase['p95_ms']:8.3f} "
                  f"worst={phase['worst_ms']:8.3f} syncs={cell['sync_calls_observed']:4d} "
                  f"bytes={cell['medium_after']['bytes_written']}")
        print(f"对照检查 {sum(1 for c in report['checks'] if c['ok'])}/{len(report['checks'])} 通过")
    elif name == "treatment":
        before, after = report["before"]["phase"], report["after"]["phase"]
        print(f"热处置（同进程同 PID={report['process_identity']['same_pid']}）:")
        print(f"  before forensic p95={before['p95_ms']} ms worst={before['worst_ms']} ms "
              f"syncs={report['before']['sync_calls_observed']}")
        print(f"  after  bundle   p95={after['p95_ms']} ms worst={after['worst_ms']} ms "
              f"syncs={report['after']['sync_calls_observed']}")
        print(f"  目标 p95 <= {report['goal_ms']} ms: {'达成' if report['goal_met'] else '未达成'}")
    elif name == "small":
        first, second = report["forensic_8"]["phase"], report["bundle_8"]["phase"]
        print("8 样本工况:")
        print(f"  forensic p95={first['p95_ms']} ms | bundle p95={second['p95_ms']} ms"
              f" | 同步次数相同={report['same_sync_calls']} | p95 差={report['p95_delta_ms']} ms")


def main():
    cli = argparse.ArgumentParser(description="批段放大长尾可复测实验台")
    sub = cli.add_subparsers(dest="command", required=True)
    for name in ("matrix", "treat", "small", "verify", "all"):
        parser = sub.add_parser(name)
        parser.add_argument("--data", default=str(DEFAULT_DATA_ROOT))
        parser.add_argument("--report-dir", default=str(DEFAULT_REPORT_DIR))
    options = cli.parse_args()
    if options.command in ("matrix", "all"):
        report, path = run_matrix(options.data, options.report_dir)
        print_summary("matrix", report)
        print(f"报告: {path}")
    if options.command in ("treat", "all"):
        report, path = run_treatment(options.data, options.report_dir)
        print_summary("treatment", report)
        print(f"报告: {path}")
    if options.command in ("small", "all"):
        report, path = run_small_probe(options.data, options.report_dir)
        print_summary("small", report)
        print(f"报告: {path}")
    if options.command == "verify":
        print(json.dumps(verify_report(options.report_dir), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
