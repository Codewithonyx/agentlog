# Design decisions

Each decision lists what was chosen, what was rejected, and why. Newest last.

## 1. Own write-ahead log instead of SQLite

**Chosen:** an append-only file of `[length][crc32c][payload]` records, written by one process.
**Rejected:** SQLite (via a Go driver).
**Why:** Milestone 2 replicates the history with Raft, and Raft replicates a log of commands. Owning that log from day one means Milestone 2 changes how records are agreed on, not how state is stored. It also keeps the project dependency-free, which made it buildable when the Go module mirror was unreachable from the build environment.
**Cost:** no queries, no compaction yet; recovery replays the whole file.

## 2. Server holds history; workers are stateless

**Chosen:** a history server that owns all state, and workers that claim runs over HTTP.
**Rejected:** workers writing to a shared database file directly.
**Why:** one writer means ordering and fencing are decided in one place. It is also the shape Temporal uses, and the shape Raft needs (a leader that sequences writes).

## 3. Validate, then log, then apply

**Chosen:** every change is a `Command`. The server validates it against current state, appends it to the log (and syncs), then applies it in memory. Only valid commands are logged.
**Why:** replaying the log on restart runs `Apply` on commands that already passed validation, so replay can never fail half way, and restart rebuilds exactly the acknowledged state (`TestRestartRebuildsState`).

## 4. Exactly-once effects = at-least-once execution + idempotent receivers

**Chosen:** a step may execute more than once; every execution carries the same key, `run-id/step-number`, and receivers deduplicate.
**Rejected:** trying to make execution itself exactly-once (impossible across crashes: the crash can land after the effect and before the record), and two-phase commit with every external service (they do not support it).
**Evidence:** chaos runs with keys on show 0 duplicate effects; the ablation with keys off shows 25 duplicates in 300 runs (2 even with the natural crash window).

## 5. Leases plus fencing epochs

**Chosen:** a claim gives a time-limited lease and bumps the run's epoch. Every write carries the epoch; stale epochs are rejected.
**Rejected:** leases alone.
**Why:** a lease alone cannot stop a worker that paused (garbage collection, a slow disk, a VM freeze) past its lease and then wakes and writes. The epoch is a fencing token: the server refuses its writes (`TestStaleWorkerIsFenced`).

## 6. The server decides timer fire times

**Chosen:** a worker sends "sleep for 3 s"; the server records `fire_at = server_now + 3 s`.
**Why:** worker clocks can be skewed; one clock (the server's) decides when a run wakes. `TestTimerFireTimeIsSetByServer`.

## 7. Return the recorded value, not the computed one

**Chosen:** after recording a step, `Step` returns the value decoded from the record, not the value the code produced.
**Why:** JSON changes some Go types (an `int` inside `map[string]any` comes back as `float64`). If the first execution saw `int` and every replay saw `float64`, the workflow could branch differently after a crash. Returning the recorded value makes first run and replay identical (`TestFirstRunAndReplaySeeTheSameValue`).

## 8. Retry only requests that never reached the server

**Chosen:** the client retries only dial errors (connection refused while the server restarts). Any other failure abandons the run; its lease expires and a replay resumes it.
**Why:** a request that may have been applied (the server crashed after appending, before replying) must not be retried blindly: the retry would append a second event. Abandoning and replaying from recorded history is always safe.

## 9. Group commit: an in-memory buffer and one flusher

**Chosen:** under the server lock a command is validated, encoded into an in-memory buffer and applied. The lock is released, then the request waits for durability. One flusher at a time takes everything buffered, writes it with a single write call and fsyncs; requests that arrive during a flush are covered by the next one. Every reply, including errors and `Get`, waits until the state it reflects is on disk.
**Rejected (1):** one fsync per write under the lock (Milestone 1, kept as `NoGroupCommit` for comparison). On a laptop disk with ~29 ms fsyncs the server managed ~35 writes per second and the chaos test stalled.
**Rejected (2), built and measured:** every request writes its own record to the file, and only the fsync is shared. On Linux this batched 3.9 records per fsync; on the Windows laptop, 1.4, because a write to a file waits while a flush of that file is running, so requests lined up behind each flush one by one. A model of that behaviour reproduced 1.4 exactly. With one flusher no write ever overlaps a flush, on any OS.
**Result:** on a modelled 29 ms disk, 8 concurrent runs went from 35 to 133 steps/s, p50 from 239 to 60 ms, 4.2 records per fsync.
**Why applying before the fsync is safe:** commands enter the buffer in the order they are applied, and recovery keeps a prefix of the log. If the server dies before a flush, that command and every later one are lost together, and none of them had been acknowledged. `Claim` also waits, so a worker never acts on history a crash could undo.
**If a write or fsync fails:** the error sticks and the server refuses further writes. After a failed fsync the OS may have dropped the dirty pages, so a later successful fsync would prove nothing (the PostgreSQL "fsyncgate" lesson).
**Monitoring must not wait on the disk:** `Stats` reads the fsync counter atomically. An earlier version took the flush lock while holding the server lock, so every stats call could stall the whole server behind a slow fsync.

## 10. Heartbeats are logged but never waited on

**Chosen:** a heartbeat is written to the log like any command, but the reply does not wait for an fsync. It becomes durable with the next fsync someone else triggers.
**Rejected (1):** fsync every heartbeat (Milestone 1). 16 runs heartbeating twice a second used most of a slow disk's sync budget.
**Rejected (2), tried and measured:** keep heartbeats in memory only and give every held lease a fresh term after a restart. This broke liveness: in a chaos test restarting the server every second, a 2 s lease was re-granted at each restart and never expired, so runs abandoned by dead workers were never reclaimed (236 of 300 finished in 3 minutes).
**Why this is safe:** leases only decide when a run may be taken over. Safety comes from fencing epochs, which are always synced. If a crash loses the newest heartbeat, the worst case is that a live worker's run is taken over and replayed; the old worker is fenced.

## 11. A claim ends the park

**Chosen:** claiming a run clears both its wake-up time and the signal it was waiting for.
**Why:** a parked run waiting for "approve" is claimable only once that signal has arrived. The claim used to clear the wake-up time but not the signal name. If the new worker consumed the signal and died before its next park, the run was left waiting for a signal that no longer existed and was never claimed again. Found by the slow-disk chaos test (299 of 300 runs, every time with seed 2), confirmed by reading the run's history out of the log, fixed with `TestRunIsReclaimableAfterConsumingItsSignal`, which fails without the fix.

## 12. How the crash-cost study measures

**Same queue, different memory.** All three modes use the same server, leases and restarts, so a crashed run is always picked up again. Only two things differ: whether step results are recorded (`workflow.Options.NoHistory`) and whether idempotency keys are stable. That isolates exactly what agentlog adds.
**Count tokens at the server side of the wire.** A counting proxy sits in front of the inference server and forwards each request with its own context, not the caller's. A real server keeps generating after the client dies, so those tokens are part of a crash's cost; counting in the agent would miss them.
**Judge customers by effects, not by the agent's opinion.** After a run, `study.Judge` looks only at what the effects service actually did: a second email, a second refund, or an email announcing a decision that did not happen. An agent's final result can disagree with what it did earlier, which is precisely the failure being measured.
**Crash rates relative to run time.** The notebook first measures how long one agent run takes on the GPU, then sets kill rates as multiples of that, so results from different hardware are comparable.
