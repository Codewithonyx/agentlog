# Dev log

Newest first.

## 2026-12-24: the crash-cost study on a real model

- Ran on Qwen3-0.6B (mini-inference-engine, Colab T4). Main study completed: at 4.4 crashes per worker per run, agentlog finished 64 of 64 runs in 172 s, keys-only and naive 16 of 64 in ten minutes. Without history a run has to get through a whole run-time without a crash, and at that rate it almost never does. I had not predicted this livelock; the fake LLM ran gentler rates.
- Customers affected: agentlog 0 everywhere, naive 4 and 9 of 64, keys-only 1. Decisions re-sampled differently in 11 to 28 runs without history.
- The agent-length runs (0 and 8 think steps) recorded 64 of 64 failed in 0.2 s with zero LLM calls: the model server had stopped answering after the 35-minute main run, and the study wrote that down as a result instead of stopping. Added a health check before each cell, an error when every run fails without an LLM answer, and an engine restart in the notebook.

## 2026-12-24: the first Colab build failed because main.go was never committed

- `stat cmd/agentlog: directory not found` on Colab. The `.gitignore` line `agentlog`, meant for the built binary, matches any file or folder with that name at any depth, so git silently skipped `cmd/agentlog/main.go`. It built on the laptop because the file was there locally; only a fresh clone showed it. Fixed by anchoring the patterns to the repo root (`/agentlog`). Lesson: test a fresh clone, not the working folder.

## 2026-12-21: crash-cost study harness

- Built `agentlog study`: three modes (agentlog, keys-only, naive) under the same random worker kills, a support agent whose every decision comes from an LLM at temperature 0.8, a token-counting proxy, and a judge of what customers received. `NoHistory` mode added to the SDK as the baseline. Process helpers moved to `internal/procs`.
- First sweep surprised me: with an agent whose one expensive step was the reply, agentlog saved little (1.80x vs 1.99x tokens at the highest crash rate). Crashes land mostly inside the long step, and every mode loses that. Added think steps (reasoning before acting, as real agents do): with 4, the gap opened to 1.36x vs 2.19x, and agentlog finished 48 runs in 32 s against 87 s.
- 25 to 30% of all tokens under crashes went to agents that were already dead, in every mode: the step in flight. Step-level logging cannot save those. Worth studying next.
- A bug in my own harness on the first try: inputs were JSON-encoded twice, so every run failed instantly with "cannot unmarshal string into Ticket". The table showed 0 of 24 done in 0 s, which made it obvious.
- Everything above used a fake LLM to validate the pipeline. The real numbers come from the Colab run on Qwen3-0.6B.

## 2026-12-18 (late): renamed from exactly-once to agentlog

- "exactly-once" named the guarantee but over-promised it: execution is at-least-once and only effects happen once, which the README itself has to explain. "agentlog" names the mechanism instead: agents whose every step lives on a log. The binary is now `agentlog`.

## 2026-12-18 (night): confirmed on the laptop

- `agentlog probe` on the laptop: a write issued during an fsync took 28.4 ms (the fsync took 31.4 ms); a normal write 0.00 ms. The Windows hypothesis behind group commit v2 is confirmed on real hardware, not just in the model.
- Chaos test: 300 of 300 in 48 s with 222 worker kills, 0 wrong results, 0 duplicates. The same test that finished 170 and then 164 of 300.
- Benchmark at 8 runs: 39 -> 155 steps/s with group commit (4.0x), p50 210 -> 66 ms, 4.2 records per fsync, matching the 29 ms model (4.2).

## 2026-12-18 (evening): group commit v1 failed on Windows, and a real liveness bug

- Second laptop run, with group commit v1: still stalled (164 of 300), and the benchmark showed only 1.4 records per fsync against 3.9 on the Linux model. Group commit was buying nothing.
- Hypothesis: on Windows a write to a file waits while a flush of that file runs. v1 had every request write to the file itself, so requests lined up behind each flush. Added that behaviour to the disk model: 1.4 records per fsync, the same number. `agentlog probe` now measures it directly on any machine.
- Group commit v2: requests only append to an in-memory buffer; one flusher writes and fsyncs. Immune by construction. 29 ms model: 133 steps/s at 8 runs, 4.2 records per fsync.
- The laptop also showed two configurations running identical code at concurrency 1 differing by 41 vs 27 steps/s: the disk drifts. The benchmark now runs each configuration for a fixed time in alternating rounds and reports the median.
- Then the slow-disk chaos test stuck at 299 of 300 with seed 2, every time. Two things found:
  - `Stats` held the server lock while waiting on the flush lock, so monitoring could stall the server behind a slow fsync. Fixed (atomic counter).
  - The real cause, read out of the stuck run's history in the log: the run had parked for "approve", been claimed, consumed the signal, and then lost its worker. Claiming never cleared the "waiting for approve" mark, so the run waited forever for a signal it had already used. This bug existed since Milestone 1; the slow disk widened the window enough to hit it. DESIGN.md decision 11. The regression test fails without the fix.
- Natural-window ablation (keys off): 0 duplicates in one 300-run sample, so re-ran with 1,000 runs: 1 duplicate. A rare race needs a big sample.

## 2026-12-18: the laptop run stalled, and group commit

- The chaos test on the Windows laptop finished only 170 of 300 runs in 3 minutes. Correctness held (0 wrong results, 0 duplicates), liveness did not.
- The benchmark explained it: one fsync on the laptop takes ~29 ms versus ~0.2 ms on the cloud VM. 24 steps/s at one run at a time; 19 steps/s at eight, with p50 380 ms. The server did one fsync per write while holding its lock, so 16 runs in flight queued behind each other.
- Reproduced it on the cloud VM by adding 29 ms to every fsync (now the `--sync-delay` option). Same stall.
- First attempt: stop logging heartbeats (they were half the writes). Not enough on its own: 153 of 300.
- Second: group commit (DESIGN.md, decision 9). On the 29 ms disk: 32 -> 126 steps/s at 8 runs, p50 240 -> 60 ms, 3.9 records per fsync. Chaos test passes in 37 s.
- But the server-kill chaos test then stalled (236 of 300). Cause: with heartbeats out of the log, a restart had to re-grant every lease from scratch, and restarting every second kept re-granting them, so dead workers' runs were never released. Fixed by logging heartbeats again but never waiting for their fsync (decision 10). Both chaos tests pass on both disks.
- Lesson: the cloud VM's fast fsync hid the whole problem. Measure on the slowest hardware you care about.

## 2026-12-18: first run on Windows

- Every test's assertions passed, but 8 tests failed in cleanup: Windows refuses to delete a file that is still open, and the tests never closed their logs. Linux allows deleting open files, so this never showed up there.
- Fix: tests now close every log they open (`t.Cleanup` in the server tests). The server code itself was fine; the bug was in the tests. Lesson: a test suite that only runs on one OS can hide resource leaks.
- Also found while checking: the chaos command reused `reference.log` from an earlier invocation, so a second run in the same data folder would compare against stale runs. It now deletes it first.

## 2026-12-17: Milestone 1 measured

- Chaos, workers killed every ~100 ms: 300 / 300 agent runs completed, every result identical to the crash-free reference, 600 / 600 effects, 0 duplicates, 26 repeat deliveries absorbed by keys. 89 kills, 9.4 s.
- Chaos with the server killed every 1 s as well: 6 server kills, same outcome. Restart replays the log; leases persist, so workers keep heartbeating through it.
- Ablation, keys off: 25 duplicate emails or refunds in 24 runs. With the crash window not widened: still 2 duplicates in 2 runs out of 300. The race is real, not a test artifact.
- Benchmark: fsync on every write costs about 5x throughput at one run at a time (4,285 vs 21,208 steps/s). Under 8 concurrent runs, p50 rises from 0.21 to 0.93 ms because writes queue for one fsync each. Group commit is the fix to try.
- These numbers are from a Linux cloud sandbox on a virtual disk. Laptop SSD numbers will differ; rerun before quoting.

## 2026-12-17: wrong turn on storage

- Planned SQLite for Milestone 1. The Go module mirror was unreachable from the build environment, so no driver could be fetched.
- Switched to writing the log directly. On reflection this is the better design: Milestone 2 replicates a log anyway (see DESIGN.md, decision 1).

## 2026-12-17: subtle issue caught in design

- JSON round trips change types: a step returning `map[string]any{"n": 7}` gives the first execution an `int` and every replay a `float64`. Fixed by always returning the value decoded from the record (DESIGN.md, decision 7), with a test.

## 2026-12-17: reference run surprise

- Expected the crash-free reference to need 3 claims per run (start, after the approval wait, after the cooldown). It needed 2: the reference sends approvals before the agent asks, so the agent never parks for them. In chaos runs approvals arrive at random times, so runs park more often (about 2.8 to 3.0 claims per run including crashes).
