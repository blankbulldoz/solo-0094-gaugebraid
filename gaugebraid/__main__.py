import argparse
from pathlib import Path

from .profile import MODES, Profile
from .server import Server
from .station import Station


def main():
    cli = argparse.ArgumentParser(description="脉栅块设备时延接收站")
    cli.add_argument("--bind", default="127.0.0.1")
    cli.add_argument("--port", default=8734, type=int)
    cli.add_argument("--mode", choices=MODES, default="bundle")
    cli.add_argument("--data", default=Path(".gaugebraid-data"), type=Path)
    cli.add_argument("--segment-kib", default=128, type=int)
    cli.add_argument("--retention-kib", default=None, type=int,
                     help="实例留证保留总量上限，默认两个单片限额，允许 64–8192")
    options = cli.parse_args()
    if not 64 <= options.segment_kib <= 8192:
        cli.error("--segment-kib 须在 64 和 8192 KiB 之间")
    budget = None
    if options.retention_kib is not None:
        if not 64 <= options.retention_kib <= 8192:
            cli.error("--retention-kib 须在 64 和 8192 KiB 之间")
        budget = options.retention_kib * 1024
    station = Station(Profile(mode=options.mode), options.data, options.segment_kib * 1024, budget)
    with Server((options.bind, options.port), station) as server:
        print(f"脉栅 HTTP {server.server_address[0]}:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            return


if __name__ == "__main__":
    main()
