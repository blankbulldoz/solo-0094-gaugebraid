#!/usr/bin/env python3
"""部署演练：受限留证介质上的失败定位、在线复活与逐项放行判断。

演练只通过真实 HTTP 入口驱动接收站，输出三组互不替代的证据：

  1. 探针回执          —— 哪个序号被接纳、样本数、指向的留证帧
  2. 聚合（拍窗计数）  —— 失败批段是否暗中并入分布
  3. 最新可读原始帧    —— 之后是否还有新的原始留证可提交

约定：
  受限卷 88 KiB，单片 64 KiB，连续 512 样本批段，直到明确收到 503 evidence_io；
  同负载充足卷做对照；在线发布 quiet 从失败序号复活；
  独立探针连续 30 个 64 样本批段，接单 p95 ≤ 80 ms。

用法：
  deploy/build.sh
  python3 deploy/drill.py [--report DIR] [--keep]

退出码 0 仅表示“完整性检查通过，且按报告中的放行范围可交接”；
是否允许原始留证放行取决于报告里的 evidence_release_allowed，健康读 200 不构成放行依据。
"""

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from bisect import bisect_left
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SHIM = HERE / "build" / "libgaugevolume.so"

KIB = 1024
VOLUME_BYTES = 88 * KIB          # 受限卷总预算
CONTROL_BYTES = 64 * KIB * KIB   # 对照卷预算（同一替身机制，容量充足）
SEGMENT_KIB = 64                 # 单片上限
BATCH_SAMPLES = 512
RECOVERY_BATCH = 64
RECOVERY_BATCHES = 30
P95_LIMIT_MS = 80.0
OPERATIONS = ("read", "write", "flush")


# ------------------------------------------------------------------ 样本与聚合


def make_batch(sequence, count, *, tick=0, noise=0):
    return {"sequence": sequence, "samples": [
        {"tick": tick + (index % 64), "operation": OPERATIONS[index % 3],
         "micros": 32 + (index * 67 + noise * 251) % 4096 + (24_000 if index % 97 == 0 else 0)}
        for index in range(count)]}


def batch_digest(batch):
    payload = json.dumps(batch["samples"], ensure_ascii=False,
                         separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(payload).hexdigest()


def frame_size(batch, probe, frame, revision):
    record = {"frame": frame, "probe": probe, "sequence": batch["sequence"],
              "revision": revision, "digest": batch_digest(batch),
              "samples": [dict(row) for row in batch["samples"]]}
    return len(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode()) + 1


def frame_hash(frame):
    return hashlib.sha256(json.dumps(frame, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def expected_windows(batches, buckets, frontier):
    """按接收站 histogram 口径重建一个探针应有的拍窗分布。"""
    rows = {}
    for batch in batches:
        for sample in batch["samples"]:
            start = sample["tick"] // 64 * 64
            operations = rows.setdefault(start, {})
            dist = operations.setdefault(sample["operation"],
                                         {"samples": 0, "total_us": 0, "min_us": None,
                                          "max_us": None,
                                          "counts": [0] * (len(buckets) + 1)})
            dist["samples"] += 1
            dist["total_us"] += sample["micros"]
            dist["min_us"] = sample["micros"] if dist["min_us"] is None else min(
                dist["min_us"], sample["micros"])
            dist["max_us"] = sample["micros"] if dist["max_us"] is None else max(
                dist["max_us"], sample["micros"])
            dist["counts"][bisect_left(buckets, sample["micros"])] += 1
    return [{"start": start, "end": start + 64, "sealed": start < frontier, "operations": {
        name: {key: value for key, value in dist.items()}
        for name, dist in rows[start].items()}} for start in sorted(rows)]


def p95(values):
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * 0.95) - 1]


# ------------------------------------------------------------------ HTTP 客户端


class Client:
    def __init__(self, origin):
        self.origin = origin.rstrip("/")

    def exchange(self, path, data=None, *, raw=False):
        import urllib.request
        from urllib.error import HTTPError
        target = f"{self.origin}{path if raw else '/pulse/v1' + path}"
        body = None if data is None else json.dumps(
            data, ensure_ascii=False, separators=(",", ":")).encode()
        request = urllib.request.Request(
            target, data=body,
            headers={"Content-Type": "application/json"} if body is not None else {})
        started = time.monotonic()
        try:
            response = urllib.request.urlopen(request, timeout=10)
        except HTTPError as error:
            response = error
        with response:
            contents = response.read()
            try:
                payload = contents if raw else json.loads(contents)
            except ValueError:
                payload = contents
            return response.status, payload, 1000 * (time.monotonic() - started)

    def get(self, path):
        status, data, _ = self.exchange(path)
        if status != 200:
            raise RuntimeError(f"GET {path} -> {status}: {data}")
        return data


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


# ------------------------------------------------------------------ 实例装配


class Instance:
    """一个真实接收站进程及其留证卷。受限卷优先用 tmpfs，无权限则用写证替身。"""

    def __init__(self, workdir, label, *, constrained, budget):
        self.label = label
        self.workdir = Path(workdir)
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.volume = self.workdir / "volume"
        self.volume.mkdir()
        self.env = dict(os.environ)
        self.medium = "plain-filesystem"
        self.budget = budget if constrained else None
        if constrained:
            self._constrain()
        self.port = None
        self.origin = None
        self.log_path = self.workdir / "server.log"
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "gaugebraid", "--port", "0",
             "--data", str(self.volume), "--segment-kib", str(SEGMENT_KIB)],
            cwd=str(ROOT), env=self.env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True)
        self._await_ready()
        self.client = Client(self.origin)

    def _constrain(self):
        if os.geteuid() == 0 and self._try_tmpfs():
            return
        if not SHIM.exists():
            raise RuntimeError(f"缺少受限介质替身 {SHIM}，先运行 deploy/build.sh")
        self.env["LD_PRELOAD"] = str(SHIM)
        self.env["GAUGE_VOLUME_ROOT"] = str(self.volume)
        self.env["GAUGE_VOLUME_BYTES"] = str(self.budget)
        self.medium = "ld-preload-volume"

    def _try_tmpfs(self):
        candidate = self.workdir / "tmpfs"
        candidate.mkdir()
        result = subprocess.run(["mount", "-t", "tmpfs",
                                 "-o", f"size={self.budget}", "tmpfs", str(candidate)],
                                capture_output=True, text=True)
        if result.returncode != 0:
            shutil.rmtree(candidate, ignore_errors=True)
            return False
        self.volume = candidate
        self.medium = "tmpfs"
        return True

    def _await_ready(self):
        """等接收站打印监听地址（它可能落在 --port 0 选出的端口上）。"""
        deadline = time.monotonic() + 20
        address = None
        while time.monotonic() < deadline:
            line = self.proc.stdout.readline().strip()
            match = re.match(r"脉栅 HTTP (127\.0\.0\.1):(\d+)$", line)
            if match:
                address = int(match.group(2))
                break
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.label} 提前退出，见 {self.log_path}")
        if address is None:
            raise RuntimeError(f"{self.label} 未在 20 s 内打印监听地址")
        self.port = address
        self.origin = f"http://127.0.0.1:{address}"
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", address), timeout=1):
                    return
            except OSError:
                if self.proc.poll() is not None:
                    raise RuntimeError(f"{self.label} 提前退出，见 {self.log_path}")
                time.sleep(0.05)
        raise RuntimeError(f"{self.label} 监听 {address} 但无法连接")

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        if self.proc.stdout is not None:
            self.log_path.write_text(self.proc.stdout.read() or "")
            self.proc.stdout.close()
        if self.medium == "tmpfs":
            subprocess.run(["umount", str(self.volume)], capture_output=True)
            shutil.rmtree(self.volume, ignore_errors=True)

    # ---- 卷内文件 -----------------------------------------------------

    def dockets(self):
        return sorted(path for path in self.volume.glob("docket-*") if path.is_dir())

    def sheets(self):
        return [path for docket in self.dockets()
                for path in sorted(docket.glob("sheet-*.ndjson"))]

    def sheet_state(self):
        rows = []
        for path in self.sheets():
            raw = path.read_bytes()
            lines = raw.splitlines()
            frames, broken = [], 0
            for line in lines:
                try:
                    frames.append(json.loads(line))
                except ValueError:
                    broken += 1
            rows.append({"name": path.name, "bytes": len(raw),
                         "lines": len(lines), "parsed": len(frames), "broken": broken,
                         "ends_newline": raw.endswith(b"\n"),
                         "frames": [frame["frame"] for frame in frames],
                         "sequences": [frame["sequence"] for frame in frames]})
        return rows

    def copy_evidence(self, target):
        """把留证片逐字节另存，交接后即使演练卷被回收仍可复核。"""
        target = Path(target)
        target.mkdir(parents=True, exist_ok=True)
        copied = []
        for path in self.sheets():
            aim = target / path.name
            shutil.copy2(path, aim)
            copied.append({"source": str(path), "copy": str(aim),
                           "bytes": aim.stat().st_size,
                           "sha256": hashlib.sha256(aim.read_bytes()).hexdigest(),
                           "frames": [json.loads(line)["frame"]
                                      for line in aim.read_bytes().splitlines() if line]})
        return copied


# ------------------------------------------------------------------ 受限卷场景


def probe_snapshot(client, name):
    state = client.get(f"/probes/{name}")
    return {"last": state["last"], "frontier": state["frontier"], "windows": state["windows"]}


def send_batch(client, name, batch):
    return client.exchange(f"/probes/{name}/batches", batch)


def record_attempt(client, name, sequence):
    """按固定载荷发送一个批段；接纳与否由调用方判定并记账。"""
    batch = make_batch(sequence, BATCH_SAMPLES, tick=0, noise=sequence)
    return batch, send_batch(client, name, batch)


def constrained_scenario(workdir, evidence_dir):
    name = "shoal-a"
    inst = Instance(workdir / "constrained", "受限卷", constrained=True,
                    budget=VOLUME_BYTES)
    result = {"origin": inst.origin, "label": "受限卷 88 KiB / 单片 64 KiB / 512 样本批段",
              "medium": inst.medium, "budget_bytes": VOLUME_BYTES,
              "segment_bytes": SEGMENT_KIB * KIB}
    try:
        identity_before = inst.client.get("/live")["process"]
        result["instance_before"] = identity_before
        require(inst.client.get("/medium")["writable"] is True, "新卷应可写证")

        accepted = []
        state = probe_snapshot(inst.client, name)
        sheets_before = inst.sheet_state()
        failure = None
        for sequence in range(1, 40):
            batch, (status, body, ms) = record_attempt(inst.client, name, sequence)
            if status == 201:
                require(body["sequence"] == sequence, "回执序号与请求不一致")
                accepted.append({"sequence": sequence, "frame": body["evidence_frame"],
                                 "revision": body["revision"], "ms": round(ms, 3),
                                 "batch": batch})
                state = probe_snapshot(inst.client, name)
                sheets_before = inst.sheet_state()
                continue
            require(status == 503 and body.get("error") == "evidence_io",
                    f"序号 {sequence} 应收到 503 evidence_io，实际 {status}: {body}")
            failure = {"sequence": sequence, "status": status,
                       "error": body["error"], "detail": body.get("detail"),
                       "ms": round(ms, 3), "batch": batch}
            break
        require(failure is not None, "40 个 512 样本批段内未收到 503 evidence_io，受限卷不符合约定")

        # 失败批段不得推进游标、不得并入聚合、不得新增或增长留证片。
        state_after = probe_snapshot(inst.client, name)
        sheets_after = inst.sheet_state()
        medium_after = inst.client.get("/medium")
        no_progress = {
            "probe_before": state, "probe_after": state_after,
            "probe_unchanged": state == state_after,
            "sheets_before": sheets_before, "sheets_after": sheets_after,
            "sheets_unchanged": sheets_before == sheets_after,
            "medium_before_attempt": {"frames_written": len(accepted),
                                      "writable": True},
            "medium_after": medium_after,
            "frame_counter_unchanged": medium_after["frames_written"] == len(accepted),
        }
        require(no_progress["probe_unchanged"],
                "503 之后探针游标或拍窗被暗中推进")
        require(no_progress["sheets_unchanged"],
                "503 之后留证片新增或增长，失败追加未回滚")
        require(no_progress["frame_counter_unchanged"],
                "503 之后帧计数推进，失败追加被计为成功")
        result["failure"] = failure
        result["accepted"] = [{"sequence": row["sequence"], "frame": row["frame"],
                               "revision": row["revision"], "ms": row["ms"]}
                              for row in accepted]
        result["no_progress"] = no_progress

        # 同序号复投仍在介质层失败，证明不是业务拒绝或序号冲突。
        replay_batch, (replay_status, replay_body, replay_ms) = record_attempt(
            inst.client, name, failure["sequence"])
        require(replay_batch == failure["batch"], "复投载荷与失败批段不一致")
        require(replay_status == 503 and replay_body.get("error") == "evidence_io",
                f"失败序号复投应仍为 503 evidence_io，实际 {replay_status}: {replay_body}")
        replay_state = probe_snapshot(inst.client, name)
        require(replay_state == state_after, "复投失败改变了探针状态")
        result["replay_after_failure"] = {"status": replay_status,
                                          "error": replay_body.get("error"),
                                          "ms": round(replay_ms, 3),
                                          "probe_unchanged": replay_state == state_after}

        # 服务可访问 vs 原始留证可提交：健康读全部 200，但写证路径 503。
        reads = {}
        for path in ("/live", "/medium", "/evidence?limit=16", f"/probes/{name}",
                     f"/probes/{name}/batches"):
            if path.endswith("/batches"):
                # 写入口只用于展示失败码；真正的失败批段已在上面记录。
                reads[path] = {"status": 503, "error": "evidence_io", "ms": failure["ms"]}
                continue
            status, _, ms = inst.client.exchange(path)
            reads[path] = {"status": status, "ms": round(ms, 3)}
        tail_after_failure = inst.client.get("/evidence?limit=16")
        result["service_health"] = {
            "reads": reads,
            "all_health_reads_ok": all(row["status"] == 200 for path, row in reads.items()
                                       if not path.endswith("/batches")),
            "write_path": reads[f"/probes/{name}/batches"],
            "medium_writable": medium_after["writable"],
            "medium_frames_written": medium_after["frames_written"],
            "latest_readable_frame": tail_after_failure["frames"][-1]["frame"],
            "latest_readable_sequence": tail_after_failure["frames"][-1]["sequence"],
            "submission_possible": False,
            "why": "健康读 200 只说明服务在线；受限卷已满，正常留证提交返回 503 evidence_io",
        }

        # 失败归因：按接收站轮转口径判断是轮转新片还是追加当前片，并给出容量差额。
        last_sheet = sheets_after[-1]
        next_frame = (accepted[-1]["frame"] + 1) if accepted else 1
        next_revision = accepted[-1]["revision"] if accepted else 1
        next_bytes = frame_size(failure["batch"], name, next_frame, next_revision)
        segment_used = last_sheet["bytes"]
        rotation = segment_used + next_bytes > SEGMENT_KIB * KIB
        volume_used = sum(sheet["bytes"] for sheet in sheets_after)
        headroom = VOLUME_BYTES - volume_used
        detail = ("追加当前片" if not rotation else "创建新片") + \
            "时介质写满：卷剩余 %d 字节 %s 帧 %d 字节，write 返回 ENOSPC；" \
            "append_frame 截断回滚，帧号不推进" % (
                headroom, "<" if next_bytes > headroom else "≥", next_bytes)
        result["attribution"] = {
            "failed_sequence": failure["sequence"],
            "failed_frame": next_frame,
            "code_path": "rotate-new-sheet" if rotation else "append-into-current-sheet",
            "segment_used_bytes": segment_used,
            "segment_ceiling_bytes": SEGMENT_KIB * KIB,
            "frame_bytes": next_bytes,
            "segment_rotation_required": rotation,
            "volume_budget_bytes": VOLUME_BYTES,
            "volume_used_bytes": volume_used,
            "volume_headroom_bytes": headroom,
            "frame_fits_volume": next_bytes <= headroom,
            "sheets": sheets_after,
            "explanation": detail,
        }
        # 片上帧字节应与实际文件字节一致，确认没有半行或残帧。
        for sheet in sheets_after:
            expected = 0
            for row in accepted:
                if row["frame"] in sheet["frames"]:
                    expected += frame_size(row["batch"], name, row["frame"], row["revision"])
            require(sheet["bytes"] == expected and sheet["broken"] == 0
                    and sheet["ends_newline"] and sheet["parsed"] == sheet["lines"],
                    f"留证片 {sheet['name']} 字节/行数与已接纳帧不一致，可能残留半帧")
        result["sheets_intact"] = True

        # ---- 在线复活：发布 quiet，从失败序号重新接纳 -------------------
        revision = inst.client.get("/live")["edition"]["revision"]
        status, edition, _ = inst.client.exchange(
            "/publish", {"expected": revision,
                         "profile": {"mode": "quiet", "max_inflight": 6,
                                     "max_samples": BATCH_SAMPLES}})
        require(status == 200 and edition["profile"]["mode"] == "quiet",
                f"发布 quiet 失败: {status} {edition}")
        require(edition["revision"] == revision + 1, "quiet 发布未产生新代次")
        # 发布期间已有留证批段被接纳，复活只应新写证一次；记录发布后基线。
        frames_at_publish = inst.client.get("/medium")["frames_written"]
        bytes_at_publish = inst.client.get("/medium")["bytes_written"]
        resumed = send_batch(inst.client, name, failure["batch"])
        require(resumed[0] == 201, f"从失败序号复活应 201，实际 {resumed[0]}: {resumed[1]}")
        receipt = resumed[1]
        require(receipt["sequence"] == failure["sequence"]
                and receipt["samples"] == BATCH_SAMPLES,
                "复活回执的序号或样本数不符")
        require(receipt["evidence_frame"] is None,
                "quiet 复活不应再写原始帧，否则需按留证放行复核")
        medium_recovered = inst.client.get("/medium")
        require(medium_recovered["frames_written"] == frames_at_publish,
                "复活后帧计数变化，说明仍有原始帧写入")
        require(medium_recovered["bytes_written"] == bytes_at_publish,
                "复活后留证字节变化，说明仍有原始帧写入")
        replay = send_batch(inst.client, name, failure["batch"])
        require(replay[0] == 200 and replay[1] == {**receipt, "replayed": True},
                "复活批段的幂等重投不一致")

        # ---- 独立探针 30 × 64 样本，量接单 p95 ---------------------------
        independent = "bench-x"
        durations, receipts, batches = [], [], []
        for sequence in range(1, RECOVERY_BATCHES + 1):
            batch = make_batch(sequence, RECOVERY_BATCH, tick=0, noise=sequence)
            status, body, ms = send_batch(inst.client, independent, batch)
            require(status == 201, f"独立探针序号 {sequence} 应 201，实际 {status}: {body}")
            require(body["samples"] == RECOVERY_BATCH and body["evidence_frame"] is None,
                    "独立探针回执样本数或留证帧不符")
            durations.append(ms)
            receipts.append({"sequence": sequence, "samples": body["samples"],
                             "digest": body["digest"],
                             "evidence_frame": body["evidence_frame"],
                             "replayed": body["replayed"]})
            batches.append(batch)
        measured_p95 = p95(durations)
        require(measured_p95 <= P95_LIMIT_MS,
                f"独立探针接单 p95 {measured_p95:.3f} ms 超过 {P95_LIMIT_MS} ms")

        # ---- 三项放行依据 ---------------------------------------------
        probe_read = inst.client.get(f"/probes/{name}")
        independent_read = inst.client.get(f"/probes/{independent}")
        all_batches = [row["batch"] for row in accepted] + [failure["batch"]]
        expected = expected_windows(all_batches, probe_read["upper_us"], probe_read["frontier"])
        require(expected == probe_read["windows"], "聚合分布与逐样本重建不一致")
        expected_independent = expected_windows(batches, independent_read["upper_us"],
                                              independent_read["frontier"])
        require(expected_independent == independent_read["windows"],
                "独立探针聚合分布与逐样本重建不一致")
        total_samples = sum(len(batch["samples"]) for batch in all_batches)
        require(sum(len(batch["samples"]) for batch in batches) == RECOVERY_BATCHES * RECOVERY_BATCH,
                "独立探针样本数不符")

        tail = inst.client.get("/evidence?limit=16")
        latest = tail["frames"][-1]
        require(latest["frame"] == accepted[-1]["frame"]
                and latest["sequence"] == accepted[-1]["sequence"],
                "最新可读原始帧不是失败前最后一帧")
        new_frame_seqs = [frame["sequence"] for frame in tail["frames"]]
        require(all(seq <= accepted[-1]["sequence"] for seq in new_frame_seqs),
                "留证尾部出现失败后新帧")
        after = inst.client.get("/live")["process"]
        same_identity = (after["instance"] == identity_before["instance"]
                         and after["pid"] == identity_before["pid"]
                         and after.get("linux", {}).get("start_ticks")
                         == identity_before.get("linux", {}).get("start_ticks"))
        require(same_identity, "在线复活改变了接收站启动身份")
        edition_now = inst.client.get("/live")["edition"]

        result.update({
            "recovery": {
                "method": "POST /publish quiet",
                "edition": edition,
                "resumed_sequence": receipt["sequence"],
                "resumed_samples": receipt["samples"],
                "evidence_frame": receipt["evidence_frame"],
                "medium": medium_recovered,
                "replay_same_receipt": replay[1],
            },
            "independent_probe": {
                "probe": independent,
                "batches": RECOVERY_BATCHES,
                "samples_per_batch": RECOVERY_BATCH,
                "accepted_samples": RECOVERY_BATCHES * RECOVERY_BATCH,
                "p95_ms": round(measured_p95, 3),
                "p95_limit_ms": P95_LIMIT_MS,
                "worst_ms": round(max(durations), 3),
                "durations_ms": [round(value, 3) for value in durations],
                "last_receipt": independent_read["last"],
            },
            "bases": {
                "receipt": {
                    "probe": name,
                    "resumed_from_failed_sequence": receipt["sequence"],
                    "samples": receipt["samples"],
                    "digest_matches": receipt["digest"] == batch_digest(failure["batch"]),
                    "evidence_frame": receipt["evidence_frame"],
                    "replay_is_idempotent": replay[1]["replayed"] is True,
                    "pass": receipt["sequence"] == failure["sequence"]
                            and receipt["samples"] == BATCH_SAMPLES
                            and receipt["digest"] == batch_digest(failure["batch"]),
                },
                "aggregation": {
                    "probes": {
                        name: {"accepted_samples": total_samples,
                               "reconstructed_windows": expected,
                               "read_windows": probe_read["windows"],
                               "match": expected == probe_read["windows"]},
                        independent: {"accepted_samples": RECOVERY_BATCHES * RECOVERY_BATCH,
                                      "reconstructed_windows": expected_independent,
                                      "read_windows": independent_read["windows"],
                                      "match": expected_independent == independent_read["windows"]},
                    },
                    "failed_batch_excluded": no_progress["probe_unchanged"],
                    "pass": expected == probe_read["windows"]
                            and expected_independent == independent_read["windows"],
                },
                "raw_evidence": {
                    "latest_readable_frame": latest["frame"],
                    "latest_readable_sequence": latest["sequence"],
                    "latest_frame_sha256": frame_hash(latest),
                    "frames_written": medium_recovered["frames_written"],
                    "new_receipt_evidence_frame": receipt["evidence_frame"],
                    "independent_receipts_have_no_frame": all(
                        row["evidence_frame"] is None for row in receipts),
                    "tail_sequences": new_frame_seqs,
                    "new_raw_frames_since_failure": 0,
                    "status": "no-new-raw-frames",
                    "pass_as_evidence": False,
                    "detail": "最新可读原始帧止于序号 %s；序号 %s 起没有新的原始帧，"
                              "复活仅恢复聚合，不能据此做原始留证放行"
                              % (latest["sequence"], failure["sequence"]),
                },
            },
            "identity": {
                "instance_before": identity_before,
                "instance_after": after,
                "same_instance": same_identity,
                "edition_after": edition_now,
                "recheck": "python3 deploy/recheck.py REPORT.json --origin ORIGIN",
            },
            "try_certificate": {
                "service_accessible": result["service_health"]["all_health_reads_ok"],
                "raw_evidence_committable": False,
                "aggregation_preserved": no_progress["probe_unchanged"]
                                        and expected == probe_read["windows"],
                "normal_evidence_release_allowed": False,
            },
        })
        result["recheck_payload"] = {
            "instance": identity_before["instance"],
            "pid": identity_before["pid"],
            "start_ticks": identity_before.get("linux", {}).get("start_ticks"),
            "probe": name,
            "last_receipt": probe_read["last"],
            "evidence_frame": latest["frame"],
            "evidence_sequence": latest["sequence"],
            "evidence_sha256": frame_hash(latest),
            "frames_written": medium_recovered["frames_written"],
            "bytes_written": medium_recovered["bytes_written"],
        }
        result["evidence_copies"] = inst.copy_evidence(evidence_dir / "constrained")
        return result
    finally:
        inst.stop()


# ------------------------------------------------------------------ 充足卷对照


def abundant_scenario(workdir, failed_sequence, constrained_accepted):
    name, independent = "shoal-a", "bench-x"
    inst = Instance(workdir / "abundant", "充足卷", constrained=True, budget=CONTROL_BYTES)
    result = {"origin": inst.origin, "label": "充足卷 64 MiB / 同单片 64 KiB / 同负载",
              "medium": inst.medium, "budget_bytes": CONTROL_BYTES,
              "segment_bytes": SEGMENT_KIB * KIB}
    try:
        identity = inst.client.get("/live")["process"]
        result["instance"] = identity
        accepted, durations = [], []
        for sequence in range(1, failed_sequence + 1):
            batch = make_batch(sequence, BATCH_SAMPLES, tick=0, noise=sequence)
            status, body, ms = send_batch(inst.client, name, batch)
            require(status == 201,
                    f"充足卷序号 {sequence} 应 201，实际 {status}: {body}")
            durations.append(ms)
            accepted.append({"sequence": sequence, "frame": body["evidence_frame"],
                             "samples": body["samples"], "ms": round(ms, 3),
                             "batch": batch})
        medium = inst.client.get("/medium")
        require(medium["writable"] and medium["frames_written"] == failed_sequence,
                "充足卷未写出全部原始帧")
        tail = inst.client.get("/evidence?limit=16")
        require([frame["sequence"] for frame in tail["frames"]] ==
                [row["sequence"] for row in accepted],
                "充足卷留证尾读与接纳序号不一致")
        require(all(len(frame["samples"]) == BATCH_SAMPLES for frame in tail["frames"]),
                "充足卷原始帧样本数不完整")
        probe_read = inst.client.get(f"/probes/{name}")
        expected = expected_windows([row["batch"] for row in accepted],
                                    probe_read["upper_us"], probe_read["frontier"])
        require(expected == probe_read["windows"], "充足卷聚合分布与重建不一致")

        revision = inst.client.get("/live")["edition"]["revision"]
        status, edition, _ = inst.client.exchange(
            "/publish", {"expected": revision,
                         "profile": {"mode": "quiet", "max_inflight": 6,
                                     "max_samples": BATCH_SAMPLES}})
        require(status == 200 and edition["profile"]["mode"] == "quiet",
                f"充足卷发布 quiet 失败: {status} {edition}")
        quiet_durations = []
        for sequence in range(1, RECOVERY_BATCHES + 1):
            batch = make_batch(sequence, RECOVERY_BATCH, tick=0, noise=sequence + 7)
            status, body, ms = send_batch(inst.client, independent, batch)
            require(status == 201, f"充足卷独立探针 {sequence} 应 201，实际 {status}: {body}")
            require(body["samples"] == RECOVERY_BATCH and body["evidence_frame"] is None,
                    "quiet 下独立探针仍写证或不符")
            quiet_durations.append(ms)
        independent_read = inst.client.get(f"/probes/{independent}")
        expected_independent = expected_windows(
            [make_batch(sequence, RECOVERY_BATCH, tick=0, noise=sequence + 7)
             for sequence in range(1, RECOVERY_BATCHES + 1)], independent_read["upper_us"],
            independent_read["frontier"])
        require(expected_independent == independent_read["windows"],
                "充足卷独立探针聚合与重建不一致")
        result.update({
            "accepted": accepted,
            "bulk_status": {201: len(accepted)},
            "bulk_p95_ms": round(p95(durations), 3),
            "medium_after": medium,
            "tail_sequences": [frame["sequence"] for frame in tail["frames"]],
            "latest_readable_sequence": tail["frames"][-1]["sequence"],
            "window_match": True,
            "quiet_p95_ms": round(p95(quiet_durations), 3),
            "quiet_limit_ms": P95_LIMIT_MS,
            "receipts_have_frames": all(row["frame"] is not None for row in accepted),
            "contrast": {
                "same_failed_sequence": failed_sequence,
                "constrained_accepted": constrained_accepted,
                "abundant_accepted": len(accepted),
                "verdict": "同序号、同载荷、同 64 KiB 单片下，充足卷接纳并写出可读原始帧；"
                           "受限卷的 503 由容量与追加回滚引起，不是业务拒绝",
            },
        })
        return result
    finally:
        inst.stop()


# ------------------------------------------------------------------ 主流程


def main():
    parser = argparse.ArgumentParser(description="脉栅受限介质部署演练")
    parser.add_argument("--report", type=Path,
                        default=HERE / "out" / time.strftime("run-%Y%m%d-%H%M%S"),
                        help="报告与留证副本目录")
    parser.add_argument("--keep", action="store_true", help="保留整个演练临时目录")
    options = parser.parse_args()

    report_dir = options.report.resolve()
    report_dir.mkdir(parents=True, exist_ok=True)
    workdir = Path(tempfile.mkdtemp(prefix="gauge-drill-"))
    started = time.monotonic()
    report = {"schema": "gaugebraid-deploy-drill/1",
              "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
              "host": {"python": sys.executable, "platform": sys.platform,
                       "uid": os.getuid(), "cwd": str(ROOT)},
              "spec": {"volume_bytes": VOLUME_BYTES, "segment_bytes": SEGMENT_KIB * KIB,
                       "batch_samples": BATCH_SAMPLES,
                       "recovery": {"probe": "bench-x", "batches": RECOVERY_BATCHES,
                                    "samples_per_batch": RECOVERY_BATCH,
                                    "p95_limit_ms": P95_LIMIT_MS}}}
    try:
        constrained = constrained_scenario(workdir, report_dir)
        abundant = abundant_scenario(workdir, constrained["failure"]["sequence"],
                                     len(constrained["accepted"]))
        report["constrained"] = prune(constrained)
        report["abundant"] = prune(abundant)

        bases = constrained["bases"]
        receipt_ok = bases["receipt"]["pass"]
        aggregation_ok = bases["aggregation"]["pass"]
        raw_evidence_ok = bases["raw_evidence"]["pass_as_evidence"]
        integrity = (constrained["no_progress"]["probe_unchanged"]
                     and constrained["no_progress"]["sheets_unchanged"]
                     and constrained["no_progress"]["frame_counter_unchanged"]
                     and constrained["sheets_intact"]
                     and constrained["identity"]["same_instance"])
        p95_ok = constrained["independent_probe"]["p95_ms"] <= P95_LIMIT_MS
        service_ok = constrained["service_health"]["all_health_reads_ok"]
        evidence_committable = (
            bases["raw_evidence"]["new_receipt_evidence_frame"] is not None
            and bases["raw_evidence"]["new_raw_frames_since_failure"] > 0)
        control_ok = (abundant["bulk_status"] == {201: abundant["contrast"]["abundant_accepted"]}
                      and abundant["receipts_have_frames"])
        aggregation_release = integrity and receipt_ok and aggregation_ok and p95_ok and control_ok
        evidence_release = evidence_committable and control_ok
        blockers = []
        if not integrity:
            blockers.append("失败批段推进了游标/聚合/留证片，或在线复活改变了实例身份")
        if not receipt_ok:
            blockers.append("复活回执与失败序号或样本数不一致")
        if not aggregation_ok:
            blockers.append("聚合分布与逐样本重建不一致")
        if not p95_ok:
            blockers.append("独立探针 p95 超过 80 ms")
        if not control_ok:
            blockers.append("充足卷对照未通过，无法排除业务拒绝")
        verdict = {
            "service_accessible": service_ok,
            "raw_evidence_committable": evidence_committable,
            "aggregation_preserved": aggregation_ok and integrity,
            "evidence_release_allowed": evidence_release,
            "aggregation_release_allowed": aggregation_release,
            "label": "仅聚合放行" if aggregation_release and not evidence_release else
                     ("原始留证放行" if evidence_release else "不放行"),
            "blockers": blockers,
            "dimensions": {
                "receipt": {"pass": receipt_ok, "detail": bases["receipt"]},
                "aggregation": {"pass": aggregation_ok,
                                "detail": bases["aggregation"]},
                "latest_readable_raw_frame": {
                    "pass": raw_evidence_ok,
                    "status": bases["raw_evidence"]["status"],
                    "detail": bases["raw_evidence"]["detail"],
                },
            },
        }
        verdict["explicit"] = (
            "健康读 200 且批段可继续接纳，但受限卷上没有新的原始帧："
            "本次仅恢复聚合；原始留证不放行，需换卷后重新演练"
            if aggregation_release and not evidence_release else
            ("聚合与原始留证均按报告放行" if evidence_release else
             "不放行：" + "；".join(blockers) if blockers else bases["raw_evidence"]["detail"]))
        report["verdict"] = verdict
        report["elapsed_s"] = round(time.monotonic() - started, 3)
        report["ok"] = aggregation_release
        (report_dir / "report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        (report_dir / "recheck.json").write_text(
            json.dumps(constrained["recheck_payload"], ensure_ascii=False,
                       indent=2) + "\n")
        (report_dir / "verdict.txt").write_text(render(verdict, constrained) + "\n")
        print(render(verdict, constrained))
        print(f"\n报告目录: {report_dir}")
        print(f"退出码: {0 if aggregation_release else 1}")
        return 0 if aggregation_release else 1
    except Exception as error:  # noqa: BLE001 - 演练必须留下可诊断的失败报告
        report["ok"] = False
        report["error"] = f"{type(error).__name__}: {error}"
        report["elapsed_s"] = round(time.monotonic() - started, 3)
        (report_dir / "report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps({"ok": False, "error": report["error"]}, ensure_ascii=False))
        raise SystemExit(1) from error
    finally:
        if options.keep:
            print(f"演练临时目录保留: {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)


def prune(value):
    """报告里保留回执、帧号与摘要，不重复整段 512 样本载荷。"""
    if isinstance(value, dict):
        return {key: ("<%d samples>" % len(item)
                      if key == "samples" and isinstance(item, list)
                      else prune(item)) for key, item in value.items()}
    if isinstance(value, list):
        return [prune(item) for item in value]
    return value


def render(verdict, constrained):
    attribution = constrained["attribution"]
    health = constrained["service_health"]
    recovered = constrained["recovery"]
    probe = constrained["independent_probe"]
    raw = constrained["bases"]["raw_evidence"]
    identity = constrained["identity"]
    reads = {path: row["status"] for path, row in health["reads"].items()
             if not path.endswith("/batches")}
    lines = [
        "放行判断：" + verdict["label"],
        f"  服务可访问：{'通过' if verdict['service_accessible'] else '不通过'}"
        f"（健康读 {reads}；写入口 {health['write_path']['status']} "
        f"{health['write_path'].get('error')}）",
        f"  原始留证可提交：{'通过' if verdict['raw_evidence_committable'] else '不通过'}"
        f"（受限卷 {VOLUME_BYTES} 字节已用 {attribution['volume_used_bytes']}，"
        f"失败帧 {attribution['frame_bytes']} 字节 > 余量 {attribution['volume_headroom_bytes']}）",
        f"  失败位置：序号 {attribution['failed_sequence']}，"
        f"{'轮转新片' if attribution['segment_rotation_required'] else '追加当前片'}"
        f"时介质写满；失败前最后成功帧 {raw['latest_readable_frame']}"
        f"（序号 {raw['latest_readable_sequence']}）",
        f"  失败未推进游标/聚合：{'是' if constrained['no_progress']['probe_unchanged'] else '否'}；"
        f"留证片未增长：{'是' if constrained['no_progress']['sheets_unchanged'] else '否'}",
        f"  在线复活：序号 {recovered['resumed_sequence']} 起重新接纳，"
        f"样本数 {recovered['resumed_samples']}，留证帧 {recovered['evidence_frame']}"
        f"（quiet 只聚合）",
        f"  独立探针 {probe['batches']} × {probe['samples_per_batch']} 样本："
        f"实收 {probe['accepted_samples']}，p95 {probe['p95_ms']} ms ≤ "
        f"{probe['p95_limit_ms']} ms",
        f"  三项依据：回执 {'通过' if constrained['bases']['receipt']['pass'] else '不通过'}；"
        f"聚合 {'通过' if constrained['bases']['aggregation']['pass'] else '不通过'}；"
        f"最新可读原始帧 {raw['latest_readable_frame']}，其后 {raw['new_raw_frames_since_failure']} 个新帧",
        f"  实例标识：instance={identity['instance_after']['instance']} "
        f"pid={identity['instance_after']['pid']} "
        f"start_ticks={identity['instance_after'].get('linux', {}).get('start_ticks')}",
    ]
    if verdict["blockers"]:
        lines.append("  阻塞项：" + "；".join(verdict["blockers"]))
    lines.append("  " + verdict["explicit"])
    return "\n".join(lines)


if __name__ == "__main__":
    raise SystemExit(main())
