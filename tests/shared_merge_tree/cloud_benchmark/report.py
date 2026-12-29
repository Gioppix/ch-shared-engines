#!/usr/bin/env python3
"""Decides each class by the rules in workloads.json.

  report.py --first results/1 results/2 results/3 results/4 results/5 [--second results/6 ... results/10]

One directory for each session, as written by run.py. A rehearsal, another version of workloads.json or a wrong number of sessions is refused.
"""
import argparse
import collections
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys

from limits import differences

HERE = Path(__file__).resolve().parent
# Quantiles of the t distribution for 97.5 %, by degrees of freedom.
T = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228, 11: 2.201, 12: 2.179, 13: 2.160,
     14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110, 18: 2.101, 19: 2.093}
# Classes whose items are percentiles. All others have one value for each item.
PERCENTILES = {"lookup_hot": ("p50", "p99"), "small_insert": ("p50", "p99"), "insert_visible": ("p50", "p95"), "read_while_inserting": ("p50", "p95"),
               "clickbench_clients": ("value", "p95")}
PINNED = "lookup_hot, our servers on as many cores"


class Refused(Exception):
    pass


def interval(values):
    """(mean, low, high) of logarithms as ratios. One value for each session."""
    mean = statistics.fmean(values)
    if len(values) < 2:
        return math.exp(mean), 0.0, math.inf
    half = T[len(values) - 1] * statistics.stdev(values) / math.sqrt(len(values))
    return math.exp(mean), math.exp(mean - half), math.exp(mean + half)


def different_answers(records):
    """The queries of `answers` with another result on the two sides, or with none."""
    result = []
    for record in records:
        if record.get("class") == "answers":
            ours, cloud = (record["results"][side][0] for side in ("ours", "cloud"))
            if ours.get("invalid") or cloud.get("invalid"):
                result.append(record["item"] + " (failed)")
            elif ours["hash"] != cloud["hash"] and (ours.get("whole") is None or ours["whole"] != cloud.get("whole")):
                result.append(record["item"] + (" (the whole result could not be compared)" if ours.get("whole_failed") or cloud.get("whole_failed") else ""))
    return result


def limits_kept(records, rigs):
    """Whether our servers had the limits of the rig, and limits.py ran on them, from the start of each run of run.py to its end. Otherwise they may
    have had more than the rig. Between two runs it may be started again, for the rule of the control queries."""
    started, finished = None, False
    for record in records:
        if "limits" not in record:
            continue
        now = [server["started"] for server in record["limits"] if server["accounts_kept"] and not differences(server, rigs[record["rig"]])]
        if not now or len(now) != len(record["limits"]) or (started and now != started):
            return False
        finished = "finished" in record
        started = None if finished else now
    return finished


def read_records(folder):
    return [json.loads(line) for line in (folder / "results.jsonl").read_text().splitlines()]


def read_session(folder, sha, rehearsal, rigs):
    """{class: {item: ratio, "failed by ours", "failed by cloud" or "failed by both"}}, the facts and the answers that differ."""
    records = read_records(folder)
    for record in records:
        if record["workloads_sha256"] != sha:
            raise Refused(f"{folder} was measured with another version of workloads.json")
        if record["rehearsal"] and not rehearsal:
            raise Refused(f"{folder} is a rehearsal")
    if not rehearsal and not limits_kept(records, rigs):
        raise Refused(f"{folder}: our servers did not have the limits of the rig from the start to the end")
    values = collections.defaultdict(lambda: collections.defaultdict(list))
    failed = collections.defaultdict(set)
    runs = collections.Counter()
    for record in records:
        if "unit" not in record or record["class"] in ("prepare", "noise", "answers", "parts after the reads", "way to the server"):
            continue
        for side, results in record["results"].items():
            for result in results:
                invalid = result.get("invalid")
                # A class that does not count has a comma after the name of the class that it repeats.
                repeated = record["class"].split(", ")[0]
                keys = [((record["class"], record["item"] if name == "value" else f"{record['item']}, {name}"), result.get(name))
                        for name in PERCENTILES.get(repeated, ("value",))]
                if repeated == "lookup_hot":
                    # The other way round than a time, so that below 1 still means that ours is better.
                    keys.append(((record["class"] + ", queries per second", record["item"]), None if invalid else 1 / result["per_second"]))
                for key, value in keys:
                    runs[(*key, "invalid" if invalid else "valid")] += 1
                    if invalid and invalid.startswith("failed"):
                        failed[key].add(side)
                    elif not invalid:
                        values[key][side].append(value)
    ratios = collections.defaultdict(dict)
    for key in {key[:2] for key in runs}:
        name, item = key
        if failed[key]:
            ratios[name][item] = "failed by both" if len(failed[key]) == 2 else f"failed by {next(iter(failed[key]))}"
            continue
        if runs[(*key, "invalid")] > 0.2 * (runs[(*key, "invalid")] + runs[(*key, "valid")]):
            if ", " in name:
                # It does not count, so the session is good without it.
                ratios[name][item] = "invalid"
                continue
            raise Refused(f"{folder}: more than 20 % invalid runs of {name}, {item}, measure it again")
        ratios[name][item] = statistics.median(values[key]["ours"]) / statistics.median(values[key]["cloud"])
    facts = next(record["facts"] for record in records if "facts" in record)
    return ratios, facts, different_answers(records) if any(record.get("class") == "answers" for record in records) else None


def scores(sessions, name):
    """The mean logarithm of the ratios of the class for each session, or why there is none."""
    result = []
    for ratios, _, _ in sessions:
        items = ratios.get(name)
        if not items:
            return "not measured"
        if "failed by ours" in items.values():
            return "lost: " + next(item for item, ratio in items.items() if ratio == "failed by ours") + " fails on our side only"
        numbers = [math.log(ratio) for ratio in items.values() if not isinstance(ratio, str)]
        if not numbers:
            return "not measured"
        result.append(statistics.fmean(numbers))
    return result


def first_verdict(values, rule):
    ratio, low, high = interval(values)
    if ratio <= rule["met"]["point_estimate_at_most"] and high <= rule["met"]["upper_end_of_interval_at_most"]:
        return "met"
    return "lost" if low > 1 else "undecided"


def decide(first, second, name, rule):
    """(verdict, text)"""
    one = scores(first, name)
    if isinstance(one, str):
        return ("lost" if one.startswith("lost") else "not measured"), one
    text = "{:.3f} ({:.3f} to {:.3f})".format(*interval(one))
    verdict = first_verdict(one, rule)
    if not second or verdict == "lost":
        return verdict, text
    two = scores(second, name)
    if isinstance(two, str):
        return ("lost" if two.startswith("lost") else "not measured"), f"{text}, second series: {two}"
    both = interval(one + two)
    text += ", second series {:.3f} ({:.3f} to {:.3f})".format(*interval(two)) + ", both {:.3f} ({:.3f} to {:.3f})".format(*both)
    if both[1] > 1:
        return "lost", text
    return ("met" if first_verdict(two, rule) == "met" and both[0] <= 1 else "not shown"), text


def without_quota(sessions, clients, rule):
    """Why lookup_hot is not met with our servers on as many cores as their quota has CPUs, or None. The kind of the CPU limit decides the percentiles
    with many clients, so the claim has to say so. A round without a number for one of the items does not show anything."""
    for name in (f"{count} clients, {percentile}" for count in clients for percentile in PERCENTILES["lookup_hot"]):
        if any(isinstance(ratios.get(PINNED, {}).get(name, "not measured"), str) for ratios, _, _ in sessions):
            return f"{name} has no number in at least one session"
    values = scores(sessions, PINNED)
    return None if first_verdict(values, rule) == "met" else "{:.3f} ({:.3f} to {:.3f})".format(*interval(values))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--first", type=Path, nargs="+", required=True)
    parser.add_argument("--second", type=Path, nargs="+", default=[])
    parser.add_argument("--rehearsal", action="store_true", help="show the numbers of a rehearsal, without a decision")
    args = parser.parse_args()
    text = (HERE / "workloads.json").read_bytes()
    workloads, sha = json.loads(text), hashlib.sha256(text).hexdigest()
    rule, count = workloads["decision"], workloads["sessions"]["final_claim"]["count"]
    claim = not args.rehearsal and len(args.first) == count and len(args.second) in (0, count)
    if not claim and not args.rehearsal and len(args.first) != workloads["sessions"]["first"]["count"]:
        raise Refused(f"a series has {count} sessions")
    first, second = ([read_session(folder, sha, args.rehearsal, workloads["rigs"]) for folder in folders] for folders in (args.first, args.second))
    drivers = {record.get("driver_sha256") for folder in [*args.first, *args.second] for record in read_records(folder)}
    if claim and (len(drivers) != 1 or None in drivers):
        raise Refused("the sessions were not all measured with the same version of run.py and connection.py")
    if not claim:
        print("NO DECISION: " + ("a rehearsal" if args.rehearsal else "the first small session") + ". The numbers only show that the scripts work.\n")
    print("| Class | Ours / Cloud, 95 % interval | Verdict |\n|---|---|---|")
    verdicts = {}
    for item in workloads["classes"]:
        verdicts[item["id"]], shown = decide(first, second, item["id"], rule)
        print(f"| {item['id']} | {shown} | {verdicts[item['id']] if claim else '-'} |")
    print("\nItems on which we are slower (geometric mean over the sessions):\n")
    for item in workloads["classes"]:
        found = collections.defaultdict(list)
        for ratios, _, _ in first + second:
            for name, ratio in ratios.get(item["id"], {}).items():
                found[name].append(ratio)
        for name, ratios in sorted(found.items()):
            words = sorted({ratio for ratio in ratios if isinstance(ratio, str)})
            if words:
                print(f"- {item['id']}, {name}: {', '.join(words)}")
            elif (ratio := math.exp(statistics.fmean(map(math.log, ratios)))) > 1:
                print(f"- {item['id']}, {name}: {ratio:.2f}" + (" **above the limit for a single item**" if ratio > rule["single_item_at_most"] else ""))
    for folder, (ratios, _, answers) in zip([*args.first, *args.second], first + second):
        print(f"\nAnswers of the 43 queries, {folder.name}: " + ("not compared" if answers is None else "all equal" if not answers else
              f"**{', '.join(answers)} differ**, also without the LIMIT."))
        for name in sorted(name for name in ratios if ", " in name):
            numbers = [math.log(ratio) for ratio in ratios[name].values() if not isinstance(ratio, str)]
            single = "; ".join(f"{item} {ratio if isinstance(ratio, str) else format(ratio, '.2f')}" for item, ratio in sorted(ratios[name].items()))
            print(f"Does not count: {name}: " + (f"{math.exp(statistics.fmean(numbers)):.3f} over {len(numbers)} items" if numbers else "failed")
                  + (f" ({single})" if len(ratios[name]) <= 4 else ""))
        if PINNED not in ratios:
            print(f"Does not count: {PINNED}: not measured")
    control = [ratios.get("control", {}) for ratios, _, _ in first + second]
    cores = [math.log(ratio) for items in control for name, ratio in items.items() if name != "one core" and not isinstance(ratio, str)]
    one = [math.log(items["one core"]) for items in control if not isinstance(items.get("one core", ""), str)]
    print("\nCPU, ours / Cloud: " + (f"all cores {math.exp(statistics.fmean(cores)):.3f}" if cores else "all cores not measured")
          + (f", one core {math.exp(statistics.fmean(one)):.3f}" if one else ", one core not measured"))
    print("CPU limit of each of our servers: " + "; ".join(sorted({str(facts["ours"].get("cpu_limit", "not known")) for _, facts, _ in first + second})))
    print("Versions: " + "; ".join(sorted({json.dumps({side: fact["version"] for side, fact in facts.items()}) for _, facts, _ in first + second})))
    if claim:
        good = [name for name, verdict in verdicts.items() if verdict == "met"]
        rest = {name: verdict for name, verdict in verdicts.items() if verdict != "met"}
        print(f"\nAt least as fast as Cloud in {len(good)} of {len(verdicts)} classes" + (f". Not: {', '.join(f'{name} ({verdict})' for name, verdict in rest.items())}" if rest else ", in all of them") + ".")
        print("Our servers had a CPU quota on larger machines, with the network and the disk of machines of the size of the rig.")
        clients = next(item["clients"] for item in workloads["classes"] if item["id"] == "lookup_hot")
        if verdicts["lookup_hot"] == "met" and (reason := without_quota(first + second, clients, rule)):
            print(f"lookup_hot is not met with our servers on as many cores: {reason}.")


if __name__ == "__main__":
    try:
        main()
    except Refused as error:
        sys.exit(f"refused: {error}")
