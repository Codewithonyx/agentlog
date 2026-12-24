Three sets of results:

- Top level: cloud VM (Linux, virtual disk, ~0.2 ms per fsync), current code.
- `slow-disk-29ms/`: same machine with `--sync-delay 29ms`, modelling the laptop's disk, current code.
- `laptop/`: the author's Windows laptop with the final code: probe, chaos (pass) and benchmark.
- `laptop-before-group-commit/`: the author's Windows laptop with the original Milestone 1 code (one fsync per write). This is the run that stalled and led to group commit.
- `laptop-group-commit-v1/`: the same laptop with the first group-commit design (requests wrote the file, fsync shared). Batched only 1.4 records per fsync on Windows, which led to v2.
- `colab-t4/`: the crash-cost study on Qwen3-0.6B (mini-inference-engine, Colab T4): calibration, the main study (4 think steps), the failed agent-length runs (kept as a record of the failure), `summary.csv` and the figure.
- `study-fake-llm/`: crash-cost study harness validation with the built-in fake LLM (not a model result).
- `probe-cloud.json`: `agentlog probe` on the cloud VM (its fsync is too fast to show whether writes wait for it).

Regenerate (current code):

    agentlog chaos --runs 300 --kill-every 100ms --seed 2 --out results/chaos-workers.json
    agentlog chaos --runs 300 --kill-every 150ms --server-kill-every 1s --seed 3 --out results/chaos-workers-and-server.json
    agentlog chaos --runs 300 --kill-every 100ms --no-idempotency --seed 2 --out results/ablation-no-keys-widened.json
    agentlog chaos --runs 1000 --kill-every 100ms --no-idempotency --crash-window 0s --seed 2 --timeout 5m --out results/ablation-no-keys-natural.json
    agentlog bench --out results/bench-durability.json

    agentlog chaos --runs 300 --kill-every 100ms --seed 2 --sync-delay 29ms --out results/slow-disk-29ms/chaos-workers.json
    agentlog chaos --runs 300 --kill-every 150ms --server-kill-every 1s --seed 3 --sync-delay 29ms --out results/slow-disk-29ms/chaos-workers-and-server.json
    agentlog bench --sync-delay 29ms --out results/slow-disk-29ms/bench-durability.json
    agentlog probe --out results/probe-cloud.json

Kill timing depends on the machine, so kill counts and seconds vary between runs; correctness numbers (completed, mismatches, duplicates) should not.
