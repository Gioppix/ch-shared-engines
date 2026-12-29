#!/usr/bin/env python3
"""Gives one of our servers what a machine of the size of the rig has, on a larger machine. Needs root, on Linux with cgroup v2.

  limits.py apply small|full --cgroup /sys/fs/cgroup/clickhouse --network ens5 --disk nvme1n1 [--cpus 3.6]
  limits.py pin   small|full --cgroup /sys/fs/cgroup/clickhouse        as many cores as the quota has CPUs
  limits.py unpin small|full --cgroup /sys/fs/cgroup/clickhouse        all cores again
  limits.py show  small|full --cgroup /sys/fs/cgroup/clickhouse --network ens5

The values are in workloads.json. The server has to run in the cgroup. `--cpus` is for the rule of the control queries.

`apply` keeps running for the whole session, because the network of a small EC2 machine has credits, one account for each direction: it can use
more than its baseline until they are used up, and gets them back while it uses less. The limit is for the whole machine. Each change is
printed with its time. When `apply` ends, the network stays at the baseline. Only `kill -9` leaves it as it was. So `show` prints, as one line of JSON,
also whether the accounts are kept, and run.py stores that at the start and at the end.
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
STATE = Path("/run/clickhouse-limits.json")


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
            change = f"{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())} {self.name}: {'has credits again' if has_credits else 'no credits left, at the baseline'}"
            print(change, flush=True)
            return [change]
        return []


def limit_network(device, limits):
    counters = Path("/sys/class/net", device, "statistics")
    if not Path("/sys/class/net", INGRESS).exists():
        subprocess.run(["ip", "link", "add", INGRESS, "type", "ifb"], check=True)
    # The default is 32 packets, and then packets are lost when many connections are at the limit.
    subprocess.run(["ip", "link", "set", INGRESS, "up", "txqueuelen", "1000"], check=True)
    out, into = Direction("out", device, counters / "tx_bytes", limits), Direction("in", INGRESS, counters / "rx_bytes", limits)
    # Only packets that leave a device can be limited, so the incoming ones go through a device of their own.
    tc("qdisc", "del", "dev", device, "ingress", check=False)
    tc("qdisc", "add", "dev", device, "handle", "ffff:", "ingress")
    tc("filter", "add", "dev", device, "parent", "ffff:", "protocol", "all", "matchall", "action", "mirred", "egress", "redirect", "dev", INGRESS)
    return out, into


def keep_accounts(directions, state):
    for number in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(number, lambda *_: sys.exit(0))
    started, last, changes = time.time(), time.monotonic(), []
    try:
        while True:
            text = json.dumps({"started": started, "at": time.time(), "changes": changes,
                               "credits_gb": {direction.name: round(direction.credits / 1e9, 3) for direction in directions}})
            # Nobody may read half a file.
            new = state.with_suffix(".new")
            new.write_text(text)
            new.replace(state)
            time.sleep(0.5)
            now = time.monotonic()
            for direction in directions:
                changes += direction.account(now - last)
            last = now
    finally:
        for direction in directions:
            set_rate(direction.device, direction.base)


def show(cgroup, network, state):
    result = {name: (cgroup / name).read_text().strip() for name in ("cpu.max", "memory.max", "io.max", "cpuset.cpus")}
    if network:
        result["network"] = {device: tc("class", "show", "dev", device, check=False).stdout.strip() for device in (network, INGRESS)}
        accounts = json.loads(state.read_text()) if state.exists() else {}
        result["accounts_kept"] = time.time() - accounts.get("at", 0) < 5
        result |= accounts
    print(json.dumps(result), flush=True)


def differences(shown, rig):
    """What one line of `show` has more than the rig. Fewer CPUs are allowed, by the rule of the control queries."""
    result, limits = [], rig["limits"]
    quota, period = shown["cpu.max"].split()
    # A shorter period with the same quota makes the slowest queries faster.
    if quota == "max" or int(period) != PERIOD_US or int(quota) > rig["cpus"] * PERIOD_US:
        result.append(f"cpu.max is {shown['cpu.max']}")
    if shown["memory.max"] != str(rig["memory_gib"] * 2**30):
        result.append(f"memory.max is {shown['memory.max']}")
    disks = [dict(pair.split("=") for pair in line.split()[1:]) for line in shown["io.max"].splitlines()]
    if disks != [{"riops": str(limits["disk_reads_per_second"]), "wiops": str(limits["disk_writes_per_second"]),
                  "rbps": str(limits["disk_read_bytes_per_second"]), "wbps": str(limits["disk_write_bytes_per_second"])}]:
        result.append(f"io.max is {shown['io.max'] or 'empty'}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["apply", "pin", "unpin", "show"])
    parser.add_argument("rig", choices=["small", "full"])
    parser.add_argument("--cgroup", type=Path, required=True)
    parser.add_argument("--network")
    parser.add_argument("--disk", help="the device with the filesystem cache, without /dev/")
    parser.add_argument("--state", type=Path, default=STATE, help="where the accounts are kept")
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
        (args.cgroup / "io.max").write_text(f"{number} riops={limits['disk_reads_per_second']} wiops={limits['disk_writes_per_second']} "
                                             f"rbps={limits['disk_read_bytes_per_second']} wbps={limits['disk_write_bytes_per_second']}")
        directions = limit_network(args.network, limits)
    elif args.action == "pin":
        (args.cgroup / "cpuset.cpus").write_text(f"0-{rig['cpus'] - 1}")
    elif args.action == "unpin":
        # The kernel refuses an empty set while the server runs, so these are all cores by name.
        (args.cgroup / "cpuset.cpus").write_text((args.cgroup.parent / "cpuset.cpus.effective").read_text())

    if args.action == "apply":
        keep_accounts(directions, args.state)
    show(args.cgroup, args.network, args.state)


if __name__ == "__main__":
    main()
