#!/usr/bin/env python3
"""按交接材料复验一个在线接收站实例。

复验只读 HTTP，不改任何状态：
  * /live 的 instance、pid、linux.start_ticks 是否还是交接时的启动身份
  * 探针回执是否仍是交接时的序号、摘要与样本数
  * /medium 的帧计数与字节计数是否与交接时一致
  * /evidence 的最新可读原始帧号、序号与帧内容摘要是否与交接时一致

用法：
  python3 deploy/recheck.py REPORT.json --origin http://127.0.0.1:8734
  python3 deploy/recheck.py recheck.json --origin http://127.0.0.1:8734
退出码 0 表示全部相符；1 表示至少一项不符（逐项打印）。
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

PREFIX = "/pulse/v1"


def get(origin, path):
    request = Request(origin.rstrip("/") + PREFIX + path)
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def frame_hash(frame):
    return hashlib.sha256(json.dumps(frame, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def recorded_from(document):
    if "recheck_payload" in document:
        return document["recheck_payload"]
    if "instance" in document and "last_receipt" in document:
        return document
    if "constrained" in document:
        return document["constrained"]["recheck_payload"]
    raise SystemExit("文件中找不到 recheck_payload")


def main():
    parser = argparse.ArgumentParser(description="脉栅交班复验")
    parser.add_argument("document", type=Path, help="report.json 或 recheck.json")
    parser.add_argument("--origin", required=True, help="在线实例地址，例如 http://127.0.0.1:8734")
    options = parser.parse_args()
    recorded = recorded_from(json.loads(options.document.read_text()))
    probe = recorded["probe"]

    _, live = get(options.origin, "/live")
    process = live["process"]
    _, read = get(options.origin, f"/probes/{probe}")
    _, medium = get(options.origin, "/medium")
    _, tail = get(options.origin, "/evidence?limit=16")

    latest = tail["frames"][-1] if tail.get("frames") else None
    checks = {
        "instance": process.get("instance") == recorded["instance"],
        "pid": process.get("pid") == recorded["pid"],
        "start_ticks": process.get("linux", {}).get("start_ticks") == recorded["start_ticks"],
        "probe": read.get("probe") == probe,
        "last_receipt": read.get("last") == recorded["last_receipt"],
        "frames_written": medium.get("frames_written") == recorded["frames_written"],
        "bytes_written": medium.get("bytes_written") == recorded["bytes_written"],
        "latest_frame_number": latest is not None
                                and latest.get("frame") == recorded["evidence_frame"],
        "latest_frame_sequence": latest is not None
                                  and latest.get("sequence") == recorded["evidence_sequence"],
        "latest_frame_sha256": latest is not None
                                and frame_hash(latest) == recorded["evidence_sha256"],
    }
    report = {
        "document": str(options.document),
        "origin": options.origin,
        "probe": probe,
        "live_instance": {"instance": process.get("instance"), "pid": process.get("pid"),
                          "start_ticks": process.get("linux", {}).get("start_ticks")},
        "recorded_instance": {"instance": recorded["instance"], "pid": recorded["pid"],
                              "start_ticks": recorded["start_ticks"]},
        "checks": checks,
        "pass": all(checks.values()),
        "latest_frame": None if latest is None else {
            "frame": latest["frame"], "sequence": latest["sequence"],
            "sha256": frame_hash(latest)},
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (URLError, TimeoutError, ConnectionError) as error:
        print(json.dumps({"pass": False, "error": f"{type(error).__name__}: {error}"},
                         ensure_ascii=False))
        raise SystemExit(1)
