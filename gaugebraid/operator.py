import argparse
import json

from .bench import drive
from .client import Client
from .inspect_run import CHECKS, run_local
from .rehearsal import rehearsal


def main():
    cli = argparse.ArgumentParser(description="脉栅值班演练客户端")
    commands = cli.add_subparsers(dest="command", required=True)
    verify = commands.add_parser("verify", help="在干净临时目录启动实例并检查公开工作流")
    verify.add_argument("workflow", choices=(*CHECKS, "all"))
    run = commands.add_parser("drive", help="按探针持续投递确定性样本并统计接纳结果")
    run.add_argument("--origin", default="http://127.0.0.1:8734")
    run.add_argument("--probes", default="rill-a,rill-b,rill-c")
    run.add_argument("--batches", type=int, default=36)
    run.add_argument("--samples", type=int, default=256)
    reconcile = commands.add_parser("reconcile", help="双探针拍窗一次性核对演练（默认隔离实例）")
    reconcile.add_argument("--origin", help="指定正在运行的接收站；缺省时使用干净临时实例")
    options = cli.parse_args()
    if options.command == "verify":
        names = CHECKS if options.workflow == "all" else (options.workflow,)
        result = {name: run_local(name) for name in names}
    elif options.command == "reconcile":
        if options.origin:
            result = rehearsal(Client(options.origin))
        else:
            result = run_local("reconcile")
    else:
        probes = options.probes.split(",")
        if len(set(probes)) != len(probes) or not 1 <= len(probes) <= 8:
            cli.error("请指定 1 至 8 个不同探针")
        if not 1 <= options.samples <= 512 or not 1 <= options.batches <= 5000:
            cli.error("每批 1 至 512 样本，每个探针 1 至 5000 批")
        client = Client(options.origin)
        before = client.get("/live")["process"]
        medium_before = client.get("/medium")
        result = drive(client, probes, options.batches, options.samples)
        result.update(process_before=before, process_after=client.get("/live")["process"],
                      medium_before=medium_before, medium_after=client.get("/medium"))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
