Measured on the author's Windows laptop, 18 Dec 2026, with the first group-commit design
(every request wrote to the file itself; only the fsync was shared).

Chaos (300 runs, workers killed every ~100 ms): 164 of 300 finished in 257 s, 1,653 kills,
0 wrong results, 0 duplicate effects. Still stalled.

Benchmark (one round, 3,200 steps per configuration):

| Configuration | Concurrency | Steps/s | p50 ms | p99 ms | Records per fsync |
| --- | ---: | ---: | ---: | ---: | ---: |
| fsync, one per write | 1 | 41 | 22.3 | 53.1 | 1.0 |
| fsync, one per write | 8 | 49 | 143.8 | 300.8 | 1.2 |
| fsync, group commit v1 | 1 | 27 | 28.6 | 285.3 | 1.0 |
| fsync, group commit v1 | 8 | 31 | 247.5 | 1336.1 | 1.4 |
| no fsync | 1 | 4,751 | 0.0 | 2.4 | |
| no fsync | 8 | 7,880 | 0.7 | 4.3 | |

Two lessons: group commit v1 batched only 1.4 records per fsync on Windows (3.9 in the
Linux model), and two configurations running identical code at concurrency 1 differed
by 41 vs 27 steps/s, so this disk's speed drifts a lot during a run. The benchmark now
runs timed, alternating rounds and reports the median.
