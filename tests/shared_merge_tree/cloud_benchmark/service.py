#!/usr/bin/env python3
"""Opens a service of ClickHouse Cloud for one session and closes it again.

  service.py status
  service.py open --address 192.0.2.1/32 --memory 8 --replicas 1 --hours 3 --state state.json --password-file password
  service.py close --state state.json

The environment has CLICKHOUSE_CLOUD_API_KEY, CLICKHOUSE_CLOUD_API_SECRET, CLICKHOUSE_CLOUD_ORGANIZATION_ID and CLICKHOUSE_CLOUD_SERVICE_ID.

`open` first writes how the service was, and starts a process of its own that calls `close` when the time is over, also if everything else is
gone. Only then it lets `--address` in and nobody else, starts the service if it is stopped, and sets a new password and the size. `close` can be repeated. It stops
the service, gives back its list of addresses and its size, and sets a password that nobody knows. It never deletes the service. The caller drops
the database before, because only `--address` can send queries.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request

ADDRESS = os.environ.get("CLICKHOUSE_CLOUD_API", "https://api.clickhouse.cloud")
SCALING = ("minReplicaMemoryGb", "maxReplicaMemoryGb", "numReplicas", "idleScaling", "idleTimeoutMinutes")


def call(method, path="", body=None, attempts=5):
    names = [os.environ["CLICKHOUSE_CLOUD_" + name] for name in ("API_KEY", "API_SECRET", "ORGANIZATION_ID", "SERVICE_ID")]
    request = urllib.request.Request(f"{ADDRESS}/v1/organizations/{names[2]}/services/{names[3]}{path}", method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json",
                                              "Authorization": "Basic " + base64.b64encode(f"{names[0]}:{names[1]}".encode()).decode()})
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.loads(response.read() or b"{}").get("result")
        except urllib.error.HTTPError as error:
            text = error.read()[:500].decode(errors="replace")
            if error.code < 500 and error.code != 429 or attempt == attempts - 1:
                raise RuntimeError(f"{method} {path or '/'}: {error.code} {text}") from None
        except OSError as error:
            if attempt == attempts - 1:
                raise RuntimeError(f"{method} {path or '/'}: {error}") from None
        time.sleep(min(30, 2 ** attempt))


def wait_for(states, seconds=900):
    end = time.monotonic() + seconds
    while (state := call("GET")["state"]) not in states:
        if time.monotonic() > end:
            raise RuntimeError(f"the service is {state}, expected {' or '.join(states)}")
        time.sleep(float(os.environ.get("SERVICE_POLL_SECONDS", "10")))
    return state


def set_password(password):
    call("PATCH", "/password", {"newPasswordHash": base64.b64encode(hashlib.sha256(password.encode()).digest()).decode()})


def set_addresses(wanted):
    """The list becomes exactly `wanted`."""
    now = call("GET")["ipAccessList"]
    key = lambda entry: (entry["source"], entry.get("description", ""))
    add = [entry for entry in wanted if key(entry) not in map(key, now)]
    remove = [entry for entry in now if key(entry) not in map(key, wanted)]
    if add or remove:
        call("PATCH", "", {"ipAccessList": {"add": add, "remove": remove}})
    if sorted(map(key, call("GET")["ipAccessList"])) != sorted(map(key, wanted)):
        raise RuntimeError("the list of addresses is not as it should be")


def status():
    service = call("GET")
    shown = {name: service.get(name) for name in ("name", "state", "tier", "provider", "region", "clickhouseVersion", *SCALING)}
    return shown | {"addresses": len(service["ipAccessList"]), "open_to_everybody": any(entry["source"].startswith("0.0.0.0") for entry in service["ipAccessList"])}


def close(path):
    """Every step is tried, whatever happens to the others. Returns the errors."""
    before, errors = json.loads(path.read_text()), []

    def step(function):
        try:
            function()
        except Exception as error:
            errors.append(str(error))

    # First, so that nobody can send a query and the money stops, even if the rest fails.
    # A stopped service refuses a new password. Then the last one stays, which only this machine has had.
    step(lambda: call("GET")["state"] == "stopped" or set_password(secrets.token_urlsafe(32)))
    step(lambda: call("GET")["state"] in ("stopped", "stopping") or call("PATCH", "/state", {"command": "stop"}))
    step(lambda: set_addresses(before["ipAccessList"]))
    step(lambda: call("PATCH", "/replicaScaling", {name: before[name] for name in SCALING if before.get(name) is not None}))
    step(lambda: wait_for(["stopped"]))
    if not errors:
        path.rename(path.with_suffix(".closed"))
    return errors


def open_service(args):
    if args.state.exists():
        raise RuntimeError(f"{args.state} exists: an earlier session was not closed")
    if args.password_file.exists():
        raise RuntimeError(f"{args.password_file} exists")
    service = call("GET")
    args.state.write_text(json.dumps({"ipAccessList": service["ipAccessList"], "state": service["state"], "until": time.time() + args.hours * 3600,
                                      **{name: service.get(name) for name in SCALING}}, indent=1))
    log = args.state.with_suffix(".guard.log").open("a")
    guard = subprocess.Popen([sys.executable, "-B", __file__, "guard", "--state", str(args.state.resolve())], stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                             start_new_session=True)
    print(f"guard {guard.pid}, closes at {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime(time.time() + args.hours * 3600))}")
    try:
        set_addresses([{"source": args.address, "description": "benchmark"}])
        password = secrets.token_urlsafe(24) + "aA1-"
        with open(os.open(args.password_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
            file.write(password)
        # A stopped service refuses a new password. Only `--address` gets in from here on.
        if call("GET")["state"] in ("stopped", "stopping"):
            wait_for(["stopped"])
            call("PATCH", "/state", {"command": "start"})
        set_password(password)
        call("PATCH", "/replicaScaling", {"minReplicaMemoryGb": args.memory, "maxReplicaMemoryGb": args.memory, "numReplicas": args.replicas,
                                          "idleScaling": True, "idleTimeoutMinutes": 5})
        wait_for(["running", "idle"])
    except BaseException as error:
        print(f"closing again: {error}", file=sys.stderr)
        for problem in close(args.state):
            print(f"close: {problem}", file=sys.stderr)
        raise
    endpoint = next(item for item in call("GET")["endpoints"] if item["protocol"] == "https")
    print(json.dumps({"host": f"{endpoint['host']}:{endpoint['port']}", "user": endpoint.get("username", "default"), **status()}))


def guard(path):
    """Closes the service when its time is over, and tries again until it is closed."""
    while path.exists():
        left = json.loads(path.read_text())["until"] - time.time()
        if left > 0:
            time.sleep(min(left, 30))
            continue
        errors = close(path)
        print(time.strftime("%Y-%m-%d %H:%M:%S"), "closed" if not errors else errors, flush=True)
        if errors:
            time.sleep(float(os.environ.get("SERVICE_POLL_SECONDS", "10")) * 3)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status")
    opening = commands.add_parser("open")
    opening.add_argument("--address", required=True)
    opening.add_argument("--memory", type=int, required=True)
    opening.add_argument("--replicas", type=int, required=True)
    opening.add_argument("--hours", type=float, required=True)
    opening.add_argument("--password-file", type=Path, required=True)
    for item in (opening, commands.add_parser("close"), commands.add_parser("guard")):
        item.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "status":
        print(json.dumps(status()))
    elif args.command == "open":
        open_service(args)
    elif args.command == "guard":
        guard(args.state)
    elif errors := close(args.state):
        sys.exit("not closed: " + "; ".join(errors))


if __name__ == "__main__":
    main()
