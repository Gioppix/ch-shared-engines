# Comparison of `SharedMergeTree` with ClickHouse Cloud

`workloads.json` is the list of everything that is measured, how often, on which data, in which cache state, and when a result counts as won. It is fixed before the first measurement on ClickHouse Cloud, so that nobody can choose workloads after seeing results. The scripts read it. A result without the SHA-256 of this file does not count, and after a change of the file both sides are measured again.

## The question

Is this `SharedMergeTree` at least as fast as ClickHouse Cloud on the same number of replicas, CPUs and memory? The answer is given for each class of workloads. There is no score over all classes, because a fast scan does not make up for a slow insert.

A class is met if our time divided by the time of Cloud is at most 1.00, and the upper end of the 95 % interval is at most 1.05. The 5 % are for the noise of the measurement only. A class is lost if the whole interval is above 1.00, or if our engine does not support it. Everything else is undecided. No single item may be above 1.25, unless it is explained and accepted. Every item on which we are slower is listed.

The claim needs all classes to be met. The sentence with the claim names what was not compared, not shown or lost, the ratios of the CPUs with all cores and with one, and both versions.

## What makes it fair

- **The same machines on paper.** The small rig has 2 replicas with 4 CPUs and 16 GiB, the full one 3 replicas with 7 CPUs and 28 GiB. We do not know the CPU model of Cloud. The queries in `control` use no storage and show how much of a difference comes from the CPU. If our CPU is more than 5 % faster, our servers get less of it before the measurement starts. That does not make a single core slower, so the ratio on one core is reported as well.
- **The same kind of CPU limit, as far as we can guess it.** Our servers have a quota of CPU time on machines with more cores, see [below](#the-cpu-limit).
- **One client.** The same machine sends the queries to both sides, in the same region, with TLS, over one connection for each client. The sides alternate for each run. Cloud is behind a balancer and our servers are not. So for the short queries and inserts the time in the server decides, and the time in the client is reported next to it.
- **The same codec and compatibility version.** Open source and Cloud have different defaults for both.
- **The same settings.** All settings that change the amount of work are set for both sides, see [below](#newer-defaults). `clickbench_hot`, `clickbench_cold` and `lookup_cold` are measured once more with the defaults of each side, for information only.
- **The same data.** The number of rows and a hash of all rows must be equal after each load.
- **Before the comparison** each session measures one side against itself. That shows how large a difference has to be to mean something.

## The CPU limit

Our servers run on machines with 16 cores and have a quota of 4 or 7 CPUs. In the first two versions of `workloads.json` they had machines with about as many cores as the rig has CPUs. The two are not the same if many clients send short queries. With a quota, the server uses many cores at once until the quota of the period is used up, and then all queries wait for the next period: most are very fast and a few are slow. With a few cores, all queries share them, and none is very fast or very slow.

We measured this with our own engine and with `ReplicatedMergeTree` before the decision. For 32 clients with point lookups on servers with 4 CPUs, the median was 1.4 ms with a quota and 6.0 ms with 4 cores, the 99th percentile 63 and 18 ms, and the queries per second were the same within 3 %. In one more round on EC2 on 2026-12-29, only with our own engine, the median was 1.5 and 6.7 ms and the 99th percentile 49 and 19 ms. Both engines behaved in the same way. So in `lookup_hot` the percentiles can compare two kinds of CPU limits instead of two engines.

**The quota makes our own score better.** With 32 clients the median gets 4.4 times better and the 99th percentile 3.4 times worse, and both have the same weight. In the round on EC2 it was 4.6 times and 2.6 times. So the ratio of the whole class gets smaller by about 6 to 13 %, if nothing changes with one client. That is more than the 5 % for the noise, so it can decide the class.

**Network and disk are limited, too.** The larger machines have more of both. So our servers get the values of machines of the size of the rig, from the lists of AWS or measured:

| | `m7gd.xlarge` (small rig) | `m7gd.2xlarge` (full rig) | `m7gd.4xlarge` (what they run on) |
|---|---:|---:|---:|
| Network, baseline, Gbit/s | 1.876 | 3.75 | 7.5 |
| Network, burst, Gbit/s | 12.5 | 15 | 15 |
| Local NVMe, random reads per second | 67,083 | 134,167 | 268,333 |
| Local NVMe, writes per second | 33,542 | 67,084 | 134,167 |
| Local NVMe, MB read per second, measured | 325 | 649 | 1,294 |
| Local NVMe, MB written per second, measured | 153 | 306 | 615 |

`limits.py` sets them, with the memory and the CPU quota. We may lose a class because of a limit, but we do not want to win one because of the machine. The limits are not exactly what EC2 does:

- EC2 gives a machine credits for the network, one account for each direction, and says that a burst lasts "typically from 5 to 60 minutes". `limits.py` keeps the same accounts, with 5 minutes, the least. It looks at them twice a second. We tested it with small values: 3 seconds at the burst value, then the baseline, in both directions.
- `limits.py` has to run for the whole session. `run.py` stores its state at the start and at the end, and `report.py` refuses a session in which it had ended or was started again in between.
- The network limit is for the whole machine, as on EC2. The packets per second and the number of connections are not limited.
- AWS lists only operations of 4 KiB for the disk, but scans and merges read and write larger blocks. So we measured the bytes per second on 2026-12-29, once on a new machine of each size, with `fio` and `--direct=1` on 60 GB that had been written before: random reads of 128 KiB with 4 jobs and a queue of 32, and writes of 1 MiB with a queue of 32, for 60 seconds each. The operations of 4 KiB were 4 to 5 % above the list of AWS on all three. Another machine of the same size can differ. Reads from the page cache in memory are not limited, as on every machine.
- What Cloud has is not known. These are the limits of our rig, and no statement about Cloud.

**That Cloud has a quota is a guess from outside.** The times of its queries with many clients had the shape of a quota in the rehearsal. We do not know how it limits the CPU. So this is what keeps everybody able to judge the choice:

- The `control` queries still decide how much CPU our servers get, and their ratio on all cores and on one core is a part of the claim.
- The queries per second of `lookup_hot` are reported next to its percentiles.
- One round of `lookup_hot` runs with our servers on as many cores as the quota has CPUs. It is reported and does not count. But if the class is met and this round is not, the sentence with the claim says so.
- The claim also says that our servers had larger machines with limits, and each result stores the CPU limit that our servers had. `run.py` and `report.py` refuse a session in which the limits for CPU, memory or disk were not those of the rig.

This was decided before any measurement of Cloud with version 3 of `workloads.json`.

## Newer defaults

`compatibility` is set to the older of the two versions, so that both sides calculate a query in the same way. Without it, one side would answer some queries from statistics and the other would read the data. But it also turns off newer defaults that have nothing to do with the calculation. With `compatibility = '26.8'` it changes more than 170 settings of version 27.1, and each of them is in one of three groups:

| Group | Settings | Value |
|---|---|---|
| What is calculated and how: plans, algorithms, formats, inserts, number of threads, which granules are skipped | all that are not named here | the one of `compatibility` |
| Only how the data of a table is loaded, and both sides have it | `load_marks_asynchronously` | the faster one on both sides |
| Only how the data of a table is loaded, and only our version has it | `load_primary_index_asynchronously`, `merge_tree_read_end_tasks_per_stream`, `min_marks_per_part_to_load_statistics`, `read_in_order_max_bytes_to_prefetch` | our default, which our users get |

Settings for things that no class uses stay in the first group, also if they are about loading: the userspace page cache, the columns cache, the distributed cache, the experimental `ReaderExecutor`, text indexes, files and data lakes.

The groups were made from the whole list and not from results. This shows the list:

```bash
diff <(clickhouse local -q "SELECT name, value FROM system.settings WHERE NOT is_obsolete ORDER BY name") \
     <(clickhouse local --compatibility 26.8 -q "SELECT name, value FROM system.settings WHERE NOT is_obsolete ORDER BY name")
```

If Cloud has a newer version by then, `compatibility` is higher and changes fewer settings. A setting that both sides have then moves to the second group before the series starts. Version 1 of `workloads.json` did not have these settings, and version 2 did not have the quota. In version 3, the time in the client decided the hot items of `many_parts`, although they are the query of `lookup_hot`. Results of different versions cannot be combined. Before version 4, one small session without a claim had already measured `many_parts` against Cloud, so this change was not made without having seen a result.

## How many sessions

A session has new machines and a new Cloud service, because the hardware can differ each time. All runs of a session share it, so a session counts as one value, however many runs it has. The interval is a t interval over the sessions. In a simulation without a true difference a bootstrap over 3 sessions contained the true value in 81 % of the cases instead of 95 %, the t interval in 95 %.

The final claim uses 5 sessions. If two sides are equally fast, the upper end stays below 1.05 only if the ratio varies between sessions by at most this much (standard deviation):

| Sessions | 3 | 4 | 5 | 6 | 8 |
|---|---|---|---|---|---|
| Largest variation | 2.0 % | 3.1 % | 3.9 % | 4.6 % | 5.8 % |

With a variation of 3 % and 5 sessions, an engine that is 5 % faster passes almost always, one that is 5 % slower never, and one that is equally fast in about half of the cases, because the point estimate must not be above 1.00. The number of sessions is fixed before a series starts. Nothing is added or left out because of a result.

Measuring again until it fits would be a way to win without being faster. So there is at most one second series, always with all classes, and both series together must have a ratio of at most 1.00 as well. A class that is lost once stays lost. In a simulation with a variation of 3 % an engine that is 2 % slower is then taken for equally fast in 7 of 100 cases, against 6 with one series and 18 with three free tries.

## Cold reads

Reads with empty caches matter most when the storage is separate, so they are left out only as the last resort. `workloads.json` has three ways to empty the caches: the `SYSTEM DROP` commands, a stop and start, and new replicas. The first one that both sides allow is used on both sides. New replicas are always possible, so these classes are always compared. Cloud can have a [distributed cache](https://clickhouse.com/blog/building-a-distributed-cache-for-s3) outside of the replicas. The first way empties it too, or it does not count as a way. After a restart its fast answers count, because its users get them. If the first way is used, one pass after a restart is measured as well and reported next to the result.

## What is not known before the first run

- Which of the ways to empty the caches Cloud allows, and whether it has a cache that outlives a stop.
- Which replica answers. Cloud has one address, and its balancer chooses a replica for each connection. Where it matters, `run.py` asks each connection for its server and opens new ones until they are as the class says: the inserts of `read_while_inserting` on another replica than the query, and those of `large_insert` divided between all replicas. Afterwards it looks into `system.query_log`, and the run is invalid if that was not the case. If the balancer does not lead to every replica, `run.py` stops before it measures these classes, because that is not a failure of Cloud. For many clients, the balancer decides, as for every user, and `report.py` prints the largest part that one replica got.
- Whether merges can be stopped there. The documentation says no. Then neither side stops them, and the number of parts has to be stable for 10 minutes before the reads.

## The scripts

| File | What it does |
|---|---|
| `run.py` | runs the classes on both sides and writes every single result, can be interrupted and goes on where it was |
| `report.py` | the decision by the rules of `workloads.json` |
| `servers.py` | the configuration of our servers and Keepers, that is all that differs from the defaults. With a certificate, the servers accept TLS, which a real session needs. If it is signed by itself, `run.py` finds it with the environment variable `SSL_CERT_FILE` |
| `limits.py` | runs on each of our servers during the session: the limits for CPU, memory, network and disk |
| `service.py` | opens the Cloud service for one client and a limited time, and closes it. After a restart of the machine that runs it, call `service.py close` |
| `connection.py` | HTTP(S) to both sides, only the standard library |

`run.py --rehearsal` uses a hundredth of the data and few runs. It works with any two servers, for example two databases on one test cluster, and `report.py` never makes a decision from it. Other than in a real session, TLS and a copy of the ClickBench files in the region are not needed.

At the start of each run, `run.py` records the commit, compiler version, CPU target, optimization flags and enabled libraries of each of our replicas in `facts.ours.build_options`. It warns if the embedded compiler or Vectorscan is missing. For example, without the embedded compiler, enabling `compile_regular_expressions` has no effect on Q28. The runner does not query `system.build_options` on Cloud.

`run.py` compares the rows after each load, the values of each lookup and the number of rows after inserts. The class `answers` compares the results of the 43 queries on both sides.

## Data

`hits` and the 43 queries come from [ClickBench](https://github.com/ClickHouse/ClickBench). Its license is CC BY-NC-SA 4.0, so `workloads.json` has only the addresses at a fixed commit and the checksums. The table `lookup` is generated from the row number, so both sides build the same rows without a download.

Whoever publishes results needs everything to repeat them: this directory, the commit and the build options of our server, the types of the machines, the version, the size and the settings of the Cloud service, and all raw results including the invalid ones.
