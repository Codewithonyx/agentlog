# agentlog

Durable execution for AI agents: every step an agent takes is recorded in a crash-safe log, so an agent killed at any moment resumes where it stopped, and its side effects (an email, a refund) happen exactly once.

The name is the design: the log is the agent's source of truth. Recovery replays it, fencing protects it, and Milestone 2 replicates it.

The project asks one question: **what does it cost to guarantee that an agent's actions happen exactly once, through process crashes, machine crashes and network partitions?** This repository is built in milestones; each one is measured before the next starts.

| Milestone | What | State |
| --- | --- | --- |
| 1 | Single-node history server with its own write-ahead log, group commit, workflow SDK, workers, chaos testing | **Done** |
| 1.5 | Study: what does a crash cost an LLM agent, with and without agentlog? | **Done on a real model** (agent-length comparison to rerun) |
| 2 | Replicate the history log with Raft | Next |
| 3 | Deterministic simulation testing of the cluster | Planned |
| 4 | Real-process fault tests with a linearizability checker | Planned |
| 5 | TLA+ model of the protocol | Planned |
| 6 | Comparison against etcd and Temporal | Planned |

## How it works

```
 agent code (Go)          worker process              history server
 ───────────────          ──────────────              ──────────────
 Step("send-email") ──▶  runs the step once,  ──▶   appends the result to its log,
                          sends idempotency key       fsyncs, then acknowledges
 crash anywhere    ──▶   another worker claims ──▶   hands back the recorded history;
                          the run and replays         recorded steps are not re-run
```

- **Exactly-once effects, stated precisely.** A step's code can run twice: a worker can die after the step ran but before its result was recorded. What happens once is the *effect*, because every execution of that step carries the same idempotency key (`run/step-number`) and the receiving service drops repeats. At-least-once execution plus idempotent receivers is the only honest way to get exactly-once effects across crashes.
- **Fencing.** Each claim bumps the run's epoch. A worker that stalls past its lease and comes back is rejected on its next write, so a zombie worker cannot corrupt history.
- **Durable timers and human approval.** `Sleep` and `WaitSignal` park the run on the server; no worker holds it while it waits.
- **Determinism check.** If replayed code asks for a different step than the one recorded at that position, the run fails loudly instead of silently diverging.
- **No dependencies.** Standard library only. The log format is `[length][crc32c][payload]`; a torn final record from a crash mid-write is detected and cut off on restart.
- **Group commit.** Requests only append to an in-memory buffer; one flusher at a time writes everything buffered and fsyncs, so requests that arrive during a flush share the next one. Every reply still waits until what it depends on is on disk.

## Milestone 1.5: what does a crash cost an LLM agent?

Durable execution is usually sold on correctness. For LLM agents there is a second question: **how much model compute does a crash waste, and what does a customer end up receiving?** LLM steps are slow, cost money, and give a different answer each time they are generated, so re-running an agent after a crash is not free and not even repeatable.

The study (`agentlog study`, `internal/study`) runs the same support agent under the same random worker kills in three modes:

| mode | step results recorded | stable idempotency keys | what it represents |
| --- | --- | --- | --- |
| `agentlog` | yes | yes | this project |
| `keys-only` | no | yes | a common half-measure: dedupe side effects, rerun the agent |
| `naive` | no | no | an agent loop that is simply restarted |

The agent thinks about the case for N LLM steps, decides on a refund (sampled, temperature 0.8), drafts a reply, emails the customer, refunds if it said yes, and writes a summary. Every LLM request goes through a counting proxy that keeps counting after the requesting agent dies (a real server keeps generating); every side effect is logged, and customers are judged only on what they actually received (`study.Judge`, unit-tested).

### Results on a real model

Qwen3-0.6B served by [mini-inference-engine](https://github.com/Codewithonyx/mini-inference-engine) on a Colab T4, 16 agents at a time, 64 runs per cell, 4 think steps. Without crashes one run took about 25 s and 388 tokens. The crash rate is how often each worker was killed per agent-run time. Raw JSON in [`results/colab-t4/`](results/colab-t4/).

![Crash cost on a real model](results/colab-t4/crash_cost.png)

| Crashes per worker per run | Mode | Finished in 10 min | Tokens per finished run vs no crashes | Customers affected |
| --- | --- | ---: | ---: | ---: |
| 1.1 | agentlog | 64 of 64 | **1.22x** | **0** |
| | keys-only | 64 of 64 | 1.73x | 1 |
| | naive | 64 of 64 | 1.74x | 4 |
| 2.2 | agentlog | 64 of 64 (121 s) | **1.34x** | **0** |
| | keys-only | 64 of 64 (590 s) | 3.38x | 0 |
| | naive | 62 of 64 | 3.60x | 9 |
| 4.4 | agentlog | **64 of 64 (172 s)** | **2.02x** | **0** |
| | keys-only | 16 of 64 | 34.9x | 0, few runs reached the email |
| | naive | 16 of 64 | 35.4x | 0, few runs reached the email |

What it shows:

- **Without recorded progress, agents stop finishing.** At the highest crash rate a run without history rarely survives a whole run-time without a crash, so it starts over again and again: keys-only and naive finished 16 of 64 runs in ten minutes, while agentlog finished all 64 in under three. That livelock is the main result.
- **Cost.** agentlog spent 1.22x to 2.02x the crash-free tokens per finished run; the others 1.73x to 35x.
- **Correctness.** agentlog affected no customer in any cell. naive sent duplicate emails or refunds, or emails that contradicted what happened, to 4 and 9 of 64 customers (6 % and 14 %; Wilson 95 % intervals 2.5 to 15 % and 7.6 to 25 %). keys-only removed the duplicates but not every contradiction (1 of 64).
- **The model changes its mind.** Without history, the refund decision was sampled again after a crash and came out differently in 11 runs at the lowest crash rate and 27 to 28 at the middle one.
- **A floor agentlog cannot remove:** 18 %, 26 % and 51 % of agentlog's tokens at the three crash rates were generated for agents already killed, i.e. the step in flight. Saving or resuming partly generated steps (perhaps by keeping their KV cache in the engine) is the next question.

Limits: one model, one seed, 64 runs per cell; the error counts are small and their intervals wide. The model answered "yes" to about 80 % of refund requests. The comparison with 0 and 8 think steps did not run: the model server had stopped answering by then (every run failed in 0.2 s without an LLM call). The study now checks the server before each cell and stops if every run fails, and the notebook restarts a dead engine; that part is to be rerun.

Before the real run, the harness was validated with a built-in fake LLM (`results/study-fake-llm/`); the real results agree with it in direction and are larger.

**Run it yourself:** `notebooks/crash_cost_study.ipynb` serves Qwen3-0.6B with mini-inference-engine on a Colab T4, calibrates crash rates to the measured agent run time, and runs all three modes (about an hour).

## Results (Milestone 1)

Raw JSON for everything below is in [`results/`](results/), one folder per machine.

### The story: a laptop broke it twice

The first version passed every test on a cloud VM. On a Windows laptop it stalled, twice, before the third version passed.

| Laptop run | Chaos test (300 runs, workers killed every ~100 ms) | Throughput, 8 runs at a time |
| --- | --- | --- |
| 1. One fsync per write | 170 of 300 finished in 3 min | 19 steps/s, p50 380 ms |
| 2. Group commit, version 1 | 164 of 300 finished | 31 steps/s, **1.4 records per fsync** |
| **3. Group commit, version 2** | **300 of 300 in 48 s, 222 kills, 0 duplicates** | **155 steps/s, p50 66 ms, 4.2 records per fsync** |

No run ever produced a wrong result or a duplicate effect: correctness held throughout, progress did not.

- **Run 1:** one fsync on that laptop takes ~30 ms (0.2 ms on the cloud VM), and the server did them one at a time.
- **Run 2:** the first group commit let every request write to the file and shared only the fsync. On the Linux model that batched 3.9 records per fsync; on Windows, 1.4. Modelling "a write to a file waits while that file is being flushed" reproduced 1.4 exactly, and `agentlog probe` then confirmed it on the laptop: a write issued during an fsync took **28.4 ms**, against 0.00 ms normally. Version 2: requests only append to a buffer in memory; one flusher writes the whole buffer and fsyncs, so no write ever overlaps a flush.
- **A real bug the slow disk exposed:** a run that consumed its approval signal and then lost its worker waited forever for a signal already used (claiming a run never cleared its "waiting for signal" mark). It only shows when a kill lands in a narrow window, which the slow disk widened. Fixed with a regression test (`docs/DEVLOG.md`).

Laptop benchmark, final code (median of 3 alternating rounds, `results/laptop/`):

| Laptop, Windows | 1 run: steps/s | p50 | 8 runs: steps/s | p50 | p99 | Records per fsync |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| fsync, one per write | 32 | 28.3 ms | 39 | 210 ms | 364 ms | 1.2 |
| **fsync, group commit** | 32 | 22.5 ms | **155** | **66 ms** | **90 ms** | **4.2** |
| no fsync (OS cache) | 4,961 | 0.00 ms | 4,150 | 1.10 ms | 10.2 ms | |

### Group commit v2 on a modelled 29 ms disk

`--sync-delay 29ms` makes any machine's fsync as slow as the laptop's. Median of 3 alternating rounds:

| 29 ms disk, 8 runs at a time | Steps/s | p50 | p99 | Records per fsync |
| --- | ---: | ---: | ---: | ---: |
| One fsync per write | 35 | 239 ms | 242 ms | 1.2 |
| **Group commit** | **133** | **60 ms** | **62 ms** | **4.2** |

| Chaos test on the 29 ms disk | Runs | Kills | Completed | Correct | Duplicate effects | Time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Workers killed every ~100 ms | 300 | 152 | 300 | 300 | 0 | 34 s |
| Workers and server killed | 300 | 123 + 17 server | 300 | 300 | 0 | 36 s |

### Cloud VM (fast disk)

| Chaos test | Runs | Kills | Completed | Correct | Duplicate effects |
| --- | ---: | ---: | ---: | ---: | ---: |
| Workers killed every ~100 ms | 300 | 71 | 300 | 300 | **0** (25 repeats absorbed by keys) |
| Workers and server killed | 300 | 43 + 6 server | 300 | 300 | **0** (19 absorbed) |
| Ablation: keys off, widened crash window | 300 | 78 | 300 | n/a | **21**, in 21 runs |
| Ablation: keys off, natural crash window | 1,000 | 61 | 1,000 | n/a | **1** |

The ablations show the keys are load-bearing: without them a crash between "step ran" and "step recorded" sends real duplicate emails and refunds. With the natural window it is rare (about 1 in 1,000 runs at this kill rate), which is exactly the kind of bug that reaches production.

| Cost per step, cloud VM (median of 3 rounds) | 1 run: steps/s | p50 | 8 runs: steps/s | p50 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| fsync, one per write | 5,455 | 0.17 ms | 8,653 | 0.89 ms | 2.73 ms |
| **fsync, group commit** | 5,372 | 0.17 ms | **14,219** | **0.48 ms** | 2.20 ms |
| no fsync (OS cache only) | 26,909 | 0.03 ms | 31,649 | 0.20 ms | 1.43 ms |

Group commit matters more the slower the disk: 1.6x here, 3.8x on the 29 ms model, 4.0x on the real laptop.

## Run it

Needs Go 1.22+ (on Windows: `winget install GoLang.Go`).

```bash
go test ./...                       # 25 tests: torn writes, group commit, fencing, leases, replay, timers, signals
go build -o agentlog ./cmd/agentlog             # on Windows: go build -o agentlog.exe ./cmd/agentlog

./agentlog probe                                                        # does this disk make writes wait for a flush?
./agentlog chaos --runs 300 --kill-every 100ms                          # kill workers (prints progress every 10 s)
./agentlog chaos --runs 300 --kill-every 150ms --server-kill-every 1s   # kill the server too
./agentlog chaos --runs 300 --kill-every 100ms --no-idempotency         # ablation (expected to fail)
./agentlog bench                                                        # durability cost per step, ~1 min
./agentlog bench --sync-delay 29ms                                      # same, on a modelled slow disk
./agentlog study                                                        # crash-cost study with a built-in fake LLM, ~6 min
./agentlog study --llm http://127.0.0.1:8000                            # same against a real /v1/completions server
```

`agentlog server` and `agentlog worker` run the pieces on their own; see `cmd/agentlog/main.go`.

## Layout

```
internal/wal       crash-safe append-only log (length + CRC records, torn-tail recovery)
internal/server    history server: commands logged, then applied; leases, epochs, timers, signals
workflow           SDK: Step, Sleep, WaitSignal, replay, idempotency keys, nondeterminism check
worker             claims runs, executes them, heartbeats
examples/agent     demo support agent: LLM calls, tool lookup, human approval, email, refund
examples/llmagent  the study's agent: think, decide, draft, email, refund, summarise, all with a real LLM
internal/study     crash-cost study: three modes, counting LLM proxy, judging what customers received
internal/llm       client for OpenAI-style /v1/completions (e.g. mini-inference-engine)
internal/procs     child processes and local services shared by chaos and study
notebooks/         Colab notebook that runs the study on a real model
internal/chaos     multi-process chaos test against a crash-free reference
internal/bench     per-step durability benchmark (timed, alternating rounds)
internal/probe     disk probe: write and fsync latency, do writes wait for a flush
docs/              design decisions and dev log
```

## Known limits (Milestone 1)

- One server: if its disk is lost, history is lost. Milestone 2 replicates the log.
- The log grows forever; no snapshots or compaction yet.
- Signals are not deduplicated: a retried signal after an ambiguous network error can be delivered twice (it stays pending, unused).
