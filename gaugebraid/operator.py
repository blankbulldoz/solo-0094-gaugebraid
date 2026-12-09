import argparse
import json

from .acceptance import BUDGET, ROUNDS, SIZE, DrillError, run_acceptance
from .bench import drive
from .client import Client
from .inspect_run import CHECKS, run_local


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
    accept = commands.add_parser("accept", help="对真实运行服务复演接单与封线的两种顺序及并发竞态")
    accept.add_argument("--origin", default="http://127.0.0.1:8734")
    accept.add_argument("--probe", default="bench-x")
    accept.add_argument("--side", default="bench-y", help="演练期间由另一路持续提交的独立探针")
    accept.add_argument("--rounds", type=int, default=ROUNDS)
    accept.add_argument("--samples", type=int, default=SIZE)
    accept.add_argument("--budget", type=float, default=BUDGET, help="整套演练的秒级上限")
    accept.add_argument("--timeout", type=float, default=1.5, help="单请求秒级超时")
    accept.add_argument("--detail", action="store_true", help="输出每轮核对明细")
    options = cli.parse_args()
    if options.command == "verify":
        names = CHECKS if options.workflow == "all" else (options.workflow,)
        result = {name: run_local(name) for name in names}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if options.command == "accept":
        if not 1 <= options.rounds <= 60:
            cli.error("请指定 1 至 60 轮演练")
        if not 1 <= options.samples <= 512:
            cli.error("每批须为 1 至 512 个样本")
        if not 1 < options.budget <= 120:
            cli.error("演练预算须大于 1 且不超过 120 秒")
        if not 0.2 <= options.timeout < options.budget:
            cli.error("单请求超时须小于整套预算")
        try:
            result = run_acceptance(Client(options.origin, timeout=options.timeout),
                                    probe=options.probe, side=options.side,
                                    rounds=options.rounds, budget=options.budget,
                                    size=options.samples)
        except DrillError as error:
            print(json.dumps({"status": "unreachable", "origin": options.origin,
                              "conclusion": f"无法对运行中的服务执行演练：{error}"},
                             ensure_ascii=False, indent=2))
            return 2
        if not options.detail:
            result = {key: value for key, value in result.items()
                      if key not in ("rounds", "final", "medium")}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["status"] in ("pass", "pass_without_evidence") else 2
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
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
