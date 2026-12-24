// Command eo runs the exactly-once agent system.
//
//	agentlog server  --addr 127.0.0.1:7070 --log data/history.log --sync always
//	agentlog worker  --server http://127.0.0.1:7070 --effects http://... --id w1
//	agentlog chaos   --runs 200 --workers 4 --kill-every 300ms --server-kill-every 3s
//	agentlog bench   --runs 20 --steps 200
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Codewithonyx/agentlog/examples/agent"
	"github.com/Codewithonyx/agentlog/examples/llmagent"
	"github.com/Codewithonyx/agentlog/internal/bench"
	"github.com/Codewithonyx/agentlog/internal/chaos"
	"github.com/Codewithonyx/agentlog/internal/client"
	"github.com/Codewithonyx/agentlog/internal/llm"
	"github.com/Codewithonyx/agentlog/internal/probe"
	"github.com/Codewithonyx/agentlog/internal/server"
	"github.com/Codewithonyx/agentlog/internal/study"
	"github.com/Codewithonyx/agentlog/internal/wal"
	"github.com/Codewithonyx/agentlog/worker"
	"github.com/Codewithonyx/agentlog/workflow"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: agentlog server|worker|chaos|bench|probe|study [flags]")
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	switch cmd {
	case "server":
		runServer(args)
	case "worker":
		runWorker(args)
	case "study":
		runStudy(os.Args[2:])
	case "probe":
		runProbe(os.Args[2:])
	case "chaos":
		runChaos(args)
	case "bench":
		runBench(args)
	default:
		fmt.Fprintln(os.Stderr, "unknown command", cmd)
		os.Exit(2)
	}
}

func runServer(args []string) {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:7070", "listen address")
	logPath := fs.String("log", "data/history.log", "history log file")
	sync := fs.String("sync", "always", "always = fsync every write, none = rely on the OS")
	lease := fs.Duration("lease", 2*time.Second, "how long a claim lasts without a heartbeat")
	syncDelay := fs.Duration("sync-delay", 0, "experiments: add this delay to every fsync to model a slower disk")
	fs.Parse(args)
	mode, err := wal.ParseSyncMode(*sync)
	if err != nil {
		log.Fatal(err)
	}
	os.MkdirAll(filepath.Dir(*logPath), 0o755)
	t0 := time.Now()
	srv, err := server.Open(server.Config{LogPath: *logPath, Sync: mode, Lease: *lease, SyncDelay: *syncDelay})
	if err != nil {
		log.Fatal(err)
	}
	st := srv.Stats()
	log.Printf("recovered %d runs (%d events) from %s in %v; listening on %s",
		st.Runs, st.Events, *logPath, time.Since(t0).Round(time.Millisecond), *addr)
	log.Fatal(http.ListenAndServe(*addr, srv.Handler()))
}

func runWorker(args []string) {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	serverURL := fs.String("server", "http://127.0.0.1:7070", "history server")
	effects := fs.String("effects", "", "side-effect service URL (for the demo agent)")
	id := fs.String("id", fmt.Sprintf("worker-%d", os.Getpid()), "worker id")
	conc := fs.Int("concurrency", 4, "runs executed at once")
	crashWindow := fs.Duration("crash-window", 0, "chaos: max random delay between a step finishing and being recorded")
	noKeys := fs.Bool("no-idempotency", false, "ablation: fresh key per attempt")
	cooldown := fs.Duration("cooldown", 150*time.Millisecond, "demo agent cooldown")
	agentName := fs.String("agent", "demo", "which agent to run: demo, or llm (the crash-cost study agent)")
	mode := fs.String("mode", "agentlog", "llm agent only: agentlog | keys-only | naive (see internal/study)")
	llmURL := fs.String("llm", "http://127.0.0.1:8000", "llm agent only: /v1/completions server")
	temp := fs.Float64("temperature", 0.8, "llm agent only: sampling temperature")
	draftTokens := fs.Int("draft-tokens", 96, "llm agent only: length of the drafted reply")
	thinkSteps := fs.Int("think-steps", 4, "llm agent only: reasoning steps before deciding")
	fs.Parse(args)

	opts := workflow.Options{DisableIdempotencyKeys: *noKeys}
	switch *mode {
	case "agentlog":
	case "keys-only":
		opts.NoHistory = true
	case "naive":
		opts.NoHistory, opts.DisableIdempotencyKeys = true, true
	default:
		log.Fatalf("unknown --mode %q", *mode)
	}
	registry := agent.Workflows(agent.Deps{EffectsURL: *effects, Cooldown: *cooldown})
	if *agentName == "llm" {
		registry = llmagent.Workflows(llmagent.Deps{LLM: llm.New(*llmURL), EffectsURL: *effects,
			Temperature: *temp, DraftTokens: *draftTokens, ThinkSteps: *thinkSteps})
	}
	if *crashWindow > 0 {
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		opts.BeforeRecord = func() { time.Sleep(time.Duration(rng.Int63n(int64(*crashWindow)))) }
	}
	w := &worker.Worker{ID: *id, Client: client.New(*serverURL), Concurrency: *conc,
		Poll: 10 * time.Millisecond, Heartbeat: 500 * time.Millisecond, Options: opts,
		Registry: registry,
		Logger:   log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)}
	w.Run(context.Background())
}

func runChaos(args []string) {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	cfg := chaos.Config{Out: os.Stderr}
	fs.IntVar(&cfg.Runs, "runs", 200, "agent runs")
	fs.IntVar(&cfg.Workers, "workers", 4, "worker processes")
	fs.IntVar(&cfg.Concurrency, "concurrency", 4, "runs per worker process at once")
	fs.DurationVar(&cfg.KillEvery, "kill-every", 300*time.Millisecond, "mean time between worker kills")
	fs.DurationVar(&cfg.ServerKillEvery, "server-kill-every", 0, "time between server kills (0 = never)")
	fs.DurationVar(&cfg.CrashWindow, "crash-window", 30*time.Millisecond, "widen the step-ran-but-not-recorded window")
	fs.BoolVar(&cfg.NoIdempotency, "no-idempotency", false, "ablation: disable idempotency keys")
	fs.StringVar(&cfg.Sync, "sync", "always", "server log sync mode")
	fs.DurationVar(&cfg.SyncDelay, "sync-delay", 0, "add this delay to every server fsync, to model a slower disk")
	fs.DurationVar(&cfg.Timeout, "timeout", 3*time.Minute, "give up after")
	fs.Int64Var(&cfg.Seed, "seed", 1, "random seed for kill timing and signal arrival")
	fs.StringVar(&cfg.DataDir, "data", filepath.Join(os.TempDir(), "agentlog-chaos"), "working directory")
	out := fs.String("out", "", "write the JSON report here too")
	fs.Parse(args)
	bin, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	cfg.Bin = bin
	rep, err := chaos.Run(cfg)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(rep.JSON())
	if *out != "" {
		os.MkdirAll(filepath.Dir(*out), 0o755)
		os.WriteFile(*out, []byte(rep.JSON()+"\n"), 0o644)
	}
	if !rep.Pass {
		os.Exit(1)
	}
}

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	dur := fs.Duration("duration", 3*time.Second, "how long to measure each configuration per round")
	rounds := fs.Int("rounds", 3, "alternating rounds; the median round is reported")
	dir := fs.String("data", filepath.Join(os.TempDir(), "agentlog-bench"), "working directory")
	out := fs.String("out", "", "write the JSON results here too")
	syncDelay := fs.Duration("sync-delay", 0, "add this delay to every fsync, to model a slower disk")
	fs.Parse(args)
	os.RemoveAll(*dir)
	os.MkdirAll(*dir, 0o755)
	var configs []bench.Config
	for _, c := range []struct {
		sync  string
		group bool
	}{{"always", false}, {"always", true}, {"none", true}} {
		for _, conc := range []int{1, 8} {
			configs = append(configs, bench.Config{Sync: c.sync, GroupCommit: c.group, Concurrency: conc})
		}
	}
	var all []bench.Result
	for round := 1; round <= *rounds; round++ {
		fmt.Fprintf(os.Stderr, "round %d of %d ...\n", round, *rounds)
		for _, c := range configs {
			r, err := bench.Run(*dir, c, *syncDelay, *dur, round)
			if err != nil {
				log.Fatal(err)
			}
			all = append(all, r)
		}
	}
	med := bench.Median(all)
	fmt.Fprintf(os.Stderr, "\nmedian of %d rounds, %v each:\n", *rounds, *dur)
	for _, r := range med {
		perSync := ""
		if r.Syncs > 0 {
			perSync = fmt.Sprintf("  %4.1f records/fsync", r.RecordsPerSync())
		}
		fmt.Fprintf(os.Stderr, "%-22s concurrency=%d  %7.0f steps/s  p50 %7.2f ms  p99 %7.2f ms%s\n",
			r.Label(), r.Concurrency, r.StepsPerSec, r.P50Ms, r.P99Ms, perSync)
	}
	b, _ := json.MarshalIndent(struct {
		Median []bench.Result `json:"median"`
		Rounds []bench.Result `json:"rounds"`
	}{med, all}, "", "  ")
	if *out != "" {
		os.MkdirAll(filepath.Dir(*out), 0o755)
		os.WriteFile(*out, append(b, '\n'), 0o644)
	}
}

func runProbe(args []string) {
	fs := flag.NewFlagSet("probe", flag.ExitOnError)
	dir := fs.String("data", filepath.Join(os.TempDir(), "agentlog-probe"), "directory on the disk to test")
	out := fs.String("out", "", "write the JSON report here too")
	fs.Parse(args)
	rep, err := probe.Run(*dir)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Fprintf(os.Stderr, "small write      p50 %7.3f ms  p99 %7.3f ms\n", rep.WriteP50Ms, rep.WriteP99Ms)
	fmt.Fprintf(os.Stderr, "write + fsync    p50 %7.3f ms  p99 %7.3f ms\n", rep.FsyncP50Ms, rep.FsyncP99Ms)
	fmt.Fprintf(os.Stderr, "write DURING an fsync  p50 %7.3f ms  (that fsync took %.3f ms)\n", rep.WriteDuringFsyncP50Ms, rep.FsyncInProbeP50Ms)
	fmt.Fprintf(os.Stderr, "=> %s\n", rep.Verdict)
	b, _ := json.MarshalIndent(rep, "", "  ")
	if *out != "" {
		os.MkdirAll(filepath.Dir(*out), 0o755)
		os.WriteFile(*out, append(b, '\n'), 0o644)
	}
}

func runStudy(args []string) {
	fs := flag.NewFlagSet("study", flag.ExitOnError)
	cfg := study.Config{Out: os.Stderr}
	fs.StringVar(&cfg.LLMURL, "llm", "", "inference server (/v1/completions); empty uses a built-in fake LLM")
	fs.DurationVar(&cfg.FakePerToken, "fake-per-token", 25*time.Millisecond, "fake LLM: time per generated token")
	modes := fs.String("modes", strings.Join(study.Modes, ","), "comma-separated: agentlog, keys-only, naive")
	kills := fs.String("kill-every", "0,4s,1s", "comma-separated mean times between worker kills (0 = no crashes)")
	fs.IntVar(&cfg.Runs, "runs", 40, "agent runs per cell")
	fs.IntVar(&cfg.Workers, "workers", 4, "worker processes")
	fs.IntVar(&cfg.Concurrency, "concurrency", 4, "runs per worker at once")
	fs.Float64Var(&cfg.Temperature, "temperature", 0.8, "sampling temperature")
	fs.IntVar(&cfg.DraftTokens, "draft-tokens", 96, "tokens in the drafted reply")
	fs.IntVar(&cfg.ThinkSteps, "think-steps", 4, "LLM reasoning steps before the agent decides (agent length)")
	fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Minute, "per cell")
	fs.Int64Var(&cfg.Seed, "seed", 1, "random seed for kill timing (and the fake LLM)")
	fs.StringVar(&cfg.DataDir, "data", filepath.Join(os.TempDir(), "agentlog-study"), "working directory")
	out := fs.String("out", "", "write the JSON report here too")
	fs.Parse(args)
	cfg.Modes = strings.Split(*modes, ",")
	for _, k := range strings.Split(*kills, ",") {
		if k == "0" {
			cfg.KillEvery = append(cfg.KillEvery, 0)
			continue
		}
		d, err := time.ParseDuration(k)
		if err != nil {
			log.Fatalf("--kill-every: %v", err)
		}
		cfg.KillEvery = append(cfg.KillEvery, d)
	}
	bin, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	cfg.Bin = bin
	rep, err := study.Run(cfg)
	if rep != nil {
		fmt.Fprint(os.Stderr, "\n"+rep.Table())
		b, _ := json.MarshalIndent(rep, "", "  ")
		if *out != "" {
			os.MkdirAll(filepath.Dir(*out), 0o755)
			os.WriteFile(*out, append(b, '\n'), 0o644)
		}
	}
	if err != nil {
		log.Fatal(err)
	}
}
