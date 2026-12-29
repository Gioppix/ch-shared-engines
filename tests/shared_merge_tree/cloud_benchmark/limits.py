#!/usr/bin/env python3
"""Gives one of our servers what a machine of the size of the rig has, on a larger machine. Needs root, on Linux with cgroup v2.

  limits.py apply small|full --cgroup /sys/fs/cgroup/clickhouse --network ens5 --disk nvme1n1 [--cpus 3.6]
  limits.py pin   small|full --cgroup /sys/fs/cgroup/clickhouse        as many cores as the quota has CPUs
  limits.py unpin small|full --cgroup /sys/fs/cgroup/clickhouse        all cores again
  limits.py show  small|full --cgroup /sys/fs/cgroup/clickhouse --network ens5

The values are in workloads.json. The server has to run in the cgroup. `--cpus` is for the rule of the control queries.

`apply` keeps running for the whole session, because the network of a small EC2 machine has credits, one account for each direction: it can use
more than its baseline until they are used up, and gets them back while it uses less. The limit is for the whole machine. Each change is
printed with its time. When `apply` ends, the network stays at the baseline.
"""
import argparse
import json
from pathlib import Path
import signal
import subprocess
import sys
import time

PERIOD_US = 100000
INGRESS = "ifb0"


def tc(*args, check=True):
    return subprocess.run(["tc", *args], check=check, text=True, capture_output=not check)


def set_rate(device, gbps):
    rate = f"{gbps * 1000:.0f}mbit"
    tc("class", "replace", "dev", device, "parent", "1:", "classid", "1:10", "htb", "rate", rate, "ceil", rate, "burst", "2mb", "cburst", "2mb", "quantum", "60000")


class Direction:
    """The traffic in one direction. `device` is where it is limited, `counter` has all bytes of the machine."""

    def __init__(self, name, device, counter, limits):
        self.name, self.device, self.counter = name, device, counter
        self.base, self.burst = limits["network_baseline_gbps"], limits["network_burst_gbps"]
        # A machine starts with all credits.
        self.full = self.credits = (self.burst - self.base) * 1e9 / 8 * limits["network_burst_seconds"]
        self.has_credits, self.seen = True, int(counter.read_text())
        tc("qdisc", "del", "dev", device, "root", check=False)
        tc("qdisc", "add", "dev", device, "root", "handle", "1:", "htb", "default", "10")
        set_rate(device, self.burst)

    def account(self, seconds):
        now = int(self.counter.read_text())
        self.credits = min(self.full, self.credits + self.base * 1e9 / 8 * seconds - (now - self.seen))
        self.seen = now
        # Back only with credits for one second, so that it does not change all the time.
        has_credits = self.credits > (0 if self.has_credits else (self.burst - self.base) * 1e9 / 8)
        if has_credits != self.has_credits:
            self.has_credits = has_credits
            set_rate(self.device, self.burst if has_credits else self.base)
            print(f"{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())} {self.name}: {'has credits again' if has_credits else 'no credits left, at the baseline'}", flush=True)


def limit_network(device, limits):
    counters = Path("/sys/class/net", device, "statistics")
    if not Path("/sys/class/net", INGRESS).exists():
        subprocess.run(["ip", "link", "add", INGRESS, "type", "ifb"], check=True)
    subprocess.run(["ip", "link", "set", INGRESS, "up"], check=True)
    out, into = Direction("out", device, counters / "tx_bytes", limits), Direction("in", INGRESS, counters / "rx_bytes", limits)
    # Only packets that leave a device can be limited, so the incoming ones go through a device of their own.
    tc("qdisc", "del", "dev", device, "ingress", check=False)
    tc("qdisc", "add", "dev", device, "handle", "ffff:", "ingress")
    tc("filter", "add", "dev", device, "parent", "ffff:", "protocol", "all", "matchall", "action", "mirred", "egress", "redirect", "dev", INGRESS)
    return out, into


def keep_accounts(directions):
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    last = time.monotonic()
    try:
        while True:
            time.sleep(0.5)
            now = time.monotonic()
            for direction in directions:
                direction.account(now - last)
            last = now
    finally:
        for direction in directions:
            set_rate(direction.device, direction.base)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["apply", "pin", "unpin", "show"])
    parser.add_argument("rig", choices=["small", "full"])
    parser.add_argument("--cgroup", type=Path, required=True)
    parser.add_argument("--network")
    parser.add_argument("--disk", help="the device with the filesystem cache, without /dev/")
    parser.add_argument("--cpus", type=float, help="less than the rig has, by the rule of the control queries")
    args = parser.parse_args()
    rig = json.loads((Path(__file__).resolve().parent / "workloads.json").read_text())["rigs"][args.rig]
    limits, cpus = rig["limits"], args.cpus or rig["cpus"]
    if cpus > rig["cpus"]:
        parser.error(f"the rig has {rig['cpus']} CPUs")

    if args.action == "apply":
        if not args.network or not args.disk:
            parser.error("--network and --disk are needed")
        (args.cgroup / "cpu.max").write_text(f"{cpus * PERIOD_US:.0f} {PERIOD_US}")
        (args.cgroup / "memory.max").write_text(str(rig["memory_gib"] * 2**30))
        number = Path("/sys/block", args.disk, "dev").read_text().strip()
        (args.cgroup / "io.max").write_text(f"{number} riops={limits['disk_reads_per_second']} wiops={limits['disk_writes_per_second']}")
        directions = limit_network(args.network, limits)
    elif args.action == "pin":
        (args.cgroup / "cpuset.cpus").write_text(f"0-{rig['cpus'] - 1}")
    elif args.action == "unpin":
        (args.cgroup / "cpuset.cpus").write_text("\n")

    for name in ("cpu.max", "memory.max", "io.max", "cpuset.cpus"):
        file = args.cgroup / name
        print(f"{name}: {file.read_text().strip() if file.exists() else 'not there'}")
    if args.network:
        print(f"network: {limits['network_baseline_gbps']} Gbit/s, up to {limits['network_burst_gbps']} for {limits['network_burst_seconds']} s")
        for device in (args.network, INGRESS):
            print(f"{device}: " + (tc("class", "show", "dev", device, check=False).stdout.strip() or "no limit"), flush=True)
    if args.action == "apply":
        keep_accounts(directions)


if __name__ == "__main__":
    main()
