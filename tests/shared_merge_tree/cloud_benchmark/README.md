# Comparison of `SharedMergeTree` with ClickHouse Cloud

`workloads.json` is the list of everything that is measured, how often, on which data, in which cache state, and when a result counts as won. It is fixed before the first measurement on ClickHouse Cloud, so that nobody can choose workloads after seeing results. The scripts read it. A result without the SHA-256 of this file does not count, and after a change of the file both sides are measured again.

## The question

Is this `SharedMergeTree` at least as fast as ClickHouse Cloud on the same number of replicas, CPUs and memory? The answer is given for each class of workloads. There is no score over all classes, because a fast scan does not make up for a slow insert.

A class is met if our time divided by the time of Cloud is at most 1.00, and the upper end of the 95 % interval is at most 1.05. The 5 % are for the noise of the measurement only. No single item may be above 1.25, unless it is explained and accepted. Every item on which we are slower is listed.

A class that our engine does not support is lost, not left out. A class that Cloud refuses, for example because a cache cannot be dropped, is not compared, and the report says why.

## What makes it fair

- **The same machines on paper.** The small rig has 2 replicas with 4 CPUs and 16 GiB, the full one 3 replicas with 7 CPUs and 28 GiB. We do not know the CPU model of Cloud. The queries in `control` use no storage and show how much of a difference comes from the CPU. They do not change the result, they explain it.
- **One client.** The same machine sends the queries to both sides, in the same region, over one connection for each client. The sides alternate for each run.
- **The same settings.** All settings that change the amount of work are set for both sides. `clickbench_hot` is measured once more with the defaults of each side, for information only.
- **The same data.** The number of rows and a hash of all rows must be equal after each load.
- **At least 3 sessions** at different times, with new machines and a new service, because the hardware can differ each time. Before the comparison each session measures one side against itself. That shows how large a difference has to be to mean something.

## What is not known before the first run

- Whether Cloud lets a user empty every cache. If not, the two cold classes and the cold part of `many_parts` are not compared.
- Whether merges can be stopped there. If not, the number of parts has to be stable for 10 minutes before the reads.

## Data

`hits` and the 43 queries come from [ClickBench](https://github.com/ClickHouse/ClickBench). Its license is CC BY-NC-SA 4.0, so `workloads.json` has only the addresses at a fixed commit and the checksums. The table `lookup` is generated from the row number, so both sides build the same rows without a download.

Whoever publishes results needs everything to repeat them: this directory, the commit and the build options of our server, the types of the machines, the version, the size and the settings of the Cloud service, and all raw results including the invalid ones.
