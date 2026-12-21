// Package chaos runs the support agent across real worker processes while
// killing workers (and optionally the server) at random, then checks that every
// run finished with the same result as a crash-free reference run and that no
// side effect happened twice.
package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Codewithonyx/agentlog/examples/agent"
	"github.com/Codewithonyx/agentlog/internal/client"
	"github.com/Codewithonyx/agentlog/internal/fakes"
	"github.com/Codewithonyx/agentlog/internal/server"
	"github.com/Codewithonyx/agentlog/internal/wal"
	"github.com/Codewithonyx/agentlog/worker"
)

type Config struct {
	Runs            int
	Workers         int
	Concurrency     int           // goroutines per worker process
	KillEvery       time.Duration // mean time between worker kills
	ServerKillEvery time.Duration // 0 = never kill the server
	CrashWindow     time.Duration // max sleep between a step finishing and being recorded
	NoIdempotency   bool          // ablation: workers send a fresh key per attempt
	Sync            string        // server log sync mode
	SyncDelay       time.Duration // added to every server fsync, to model a slower disk
	Timeout         time.Duration
	Seed            int64
	DataDir         string
	Bin             string // path to the agentlog binary (os.Executable)
	Out             io.Writer
}

type Report struct {
	Config struct {
		Runs, Workers, Concurrency                    int
		KillEveryMs, ServerKillEveryMs, CrashWindowMs int64
		NoIdempotency                                 bool
		Sync                                          string
		SyncDelayMs                                   int64
		Seed                                          int64
	} `json:"config"`
	Seconds         float64           `json:"seconds"`
	WorkerKills     int               `json:"worker_kills"`
	ServerKills     int               `json:"server_kills"`
	Completed       int               `json:"completed"`
	Failed          int               `json:"failed"`
	Unfinished      int               `json:"unfinished"`
	ResultMismatch  int               `json:"result_mismatches"`
	Claims          int               `json:"claims"`         // every time a worker took a run
	ClaimsPerRun    float64           `json:"claims_per_run"` // 1 run parks twice, so 3 is the crash-free minimum
	ReferenceClaims float64           `json:"reference_claims_per_run"`
	Effects         fakes.EffectStats `json:"effects"`
	ExpectedEffects int               `json:"expected_effects"` // 2 per run: one email, one refund
	Pass            bool              `json:"pass"`
	Failures        []string          `json:"failures,omitempty"`
}

func inputs(n int) []agent.Input {
	out := make([]agent.Input, n)
	for i := range out {
		out[i] = agent.Input{
			Ticket:   fmt.Sprintf("ticket %d: my order #%d arrived damaged", i, 1000+i),
			Customer: fmt.Sprintf("customer-%d", i%17),
			Amount:   10 + (i*37)%190,
		}
	}
	return out
}

func approver(i int) string { return fmt.Sprintf("reviewer-%d", i%3) }
func runID(i int) string    { return fmt.Sprintf("run-%04d", i) }

// listen starts an HTTP server on a free local port.
func listen(h http.Handler) (string, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	return "http://" + ln.Addr().String(), func() { srv.Close() }, nil
}

func freePort() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

// reference runs every input once, in-process, with no faults.
func reference(cfg Config, cooldown time.Duration) (map[string]string, float64, error) {
	eff := fakes.NewEffects()
	effURL, stopEff, err := listen(eff.Handler())
	if err != nil {
		return nil, 0, err
	}
	defer stopEff()
	refLog := filepath.Join(cfg.DataDir, "reference.log")
	os.Remove(refLog) // start clean: a log from an earlier run would already hold these runs
	srv, err := server.Open(server.Config{LogPath: refLog, Sync: wal.SyncNone})
	if err != nil {
		return nil, 0, err
	}
	defer srv.Close()
	url, stop, err := listen(srv.Handler())
	if err != nil {
		return nil, 0, err
	}
	defer stop()
	cl := client.New(url)
	for i, in := range inputs(cfg.Runs) {
		cl.Create(runID(i), "support-agent", in)
		cl.Signal(runID(i), "approve", approver(i))
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker.Worker{ID: "reference", Client: cl, Concurrency: 8, Poll: 5 * time.Millisecond, Heartbeat: 500 * time.Millisecond,
		Registry: agent.Workflows(agent.Deps{EffectsURL: effURL, Cooldown: cooldown})}
	go w.Run(ctx)
	defer cancel()
	deadline := time.Now().Add(cfg.Timeout)
	for time.Now().Before(deadline) {
		if st := srv.Stats(); st.Completed+st.Failed == cfg.Runs {
			results := map[string]string{}
			for i := 0; i < cfg.Runs; i++ {
				v, _ := srv.Get(runID(i))
				if v.Status != "completed" {
					return nil, 0, fmt.Errorf("reference run %s %s: %s", v.ID, v.Status, v.Error)
				}
				results[v.ID] = string(v.Result)
			}
			return results, float64(st.Claims) / float64(cfg.Runs), nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, 0, fmt.Errorf("reference run timed out")
}

type proc struct {
	mu   sync.Mutex
	cmd  *exec.Cmd
	args []string
	log  string
}

func (p *proc) start(bin string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, err := os.OpenFile(p.log, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(bin, p.args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		return err
	}
	p.cmd = cmd
	go func() { cmd.Wait(); f.Close() }()
	return nil
}

// kill is SIGKILL on Unix and TerminateProcess on Windows: no cleanup runs.
func (p *proc) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil && p.cmd.Process != nil {
		p.cmd.Process.Kill()
		p.cmd.Process.Wait()
	}
}

func Run(cfg Config) (*Report, error) {
	rep := &Report{}
	rep.Config.Runs, rep.Config.Workers, rep.Config.Concurrency = cfg.Runs, cfg.Workers, cfg.Concurrency
	rep.Config.KillEveryMs, rep.Config.ServerKillEveryMs = cfg.KillEvery.Milliseconds(), cfg.ServerKillEvery.Milliseconds()
	rep.Config.CrashWindowMs, rep.Config.NoIdempotency = cfg.CrashWindow.Milliseconds(), cfg.NoIdempotency
	rep.Config.Sync, rep.Config.Seed, rep.Config.SyncDelayMs = cfg.Sync, cfg.Seed, cfg.SyncDelay.Milliseconds()
	rng := rand.New(rand.NewSource(cfg.Seed))
	logf := func(f string, a ...any) {
		if cfg.Out != nil {
			fmt.Fprintf(cfg.Out, f+"\n", a...)
		}
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	const cooldown = 150 * time.Millisecond

	logf("reference run: %d agents, no faults ...", cfg.Runs)
	ref, refClaims, err := reference(cfg, cooldown)
	if err != nil {
		return nil, err
	}
	rep.ReferenceClaims = refClaims

	eff := fakes.NewEffects()
	effURL, stopEff, err := listen(eff.Handler())
	if err != nil {
		return nil, err
	}
	defer stopEff()

	addr, err := freePort()
	if err != nil {
		return nil, err
	}
	serverURL := "http://" + addr
	logPath := filepath.Join(cfg.DataDir, "chaos.log")
	os.Remove(logPath)
	srvProc := &proc{log: filepath.Join(cfg.DataDir, "server.out"),
		args: []string{"server", "--addr", addr, "--log", logPath, "--sync", cfg.Sync, "--sync-delay", cfg.SyncDelay.String()}}
	if err := srvProc.start(cfg.Bin); err != nil {
		return nil, err
	}
	defer srvProc.kill()

	workers := make([]*proc, cfg.Workers)
	for i := range workers {
		args := []string{"worker", "--server", serverURL, "--effects", effURL, "--id", fmt.Sprintf("w%d", i),
			"--concurrency", fmt.Sprint(cfg.Concurrency), "--crash-window", cfg.CrashWindow.String(),
			"--cooldown", cooldown.String()}
		if cfg.NoIdempotency {
			args = append(args, "--no-idempotency")
		}
		workers[i] = &proc{args: args, log: filepath.Join(cfg.DataDir, fmt.Sprintf("worker%d.out", i))}
		if err := workers[i].start(cfg.Bin); err != nil {
			return nil, err
		}
	}
	defer func() {
		for _, w := range workers {
			w.kill()
		}
	}()

	cl := client.New(serverURL)
	start := time.Now()
	for i, in := range inputs(cfg.Runs) {
		if err := cl.Create(runID(i), "support-agent", in); err != nil {
			return nil, fmt.Errorf("create: %w", err)
		}
	}
	// Approvals arrive at random times: some before the agent asks, some after.
	var sigWG sync.WaitGroup
	for i := 0; i < cfg.Runs; i++ {
		delay := time.Duration(rng.Int63n(int64(2 * time.Second)))
		sigWG.Add(1)
		go func(i int, delay time.Duration) {
			defer sigWG.Done()
			time.Sleep(delay)
			for attempt := 0; attempt < 20; attempt++ {
				if err := cl.Signal(runID(i), "approve", approver(i)); err == nil {
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
		}(i, delay)
	}

	var serverMu sync.Mutex      // the monitor must not read stats mid-restart
	var workerKills atomic.Int64 // written by the killer, read by the progress line
	done := make(chan struct{})
	var killWG sync.WaitGroup
	killWG.Add(1)
	go func() { // worker killer
		defer killWG.Done()
		for {
			wait := cfg.KillEvery/2 + time.Duration(rng.Int63n(int64(cfg.KillEvery)+1))
			select {
			case <-done:
				return
			case <-time.After(wait):
			}
			w := workers[rng.Intn(len(workers))]
			w.kill()
			workerKills.Add(1)
			w.start(cfg.Bin)
		}
	}()
	if cfg.ServerKillEvery > 0 {
		killWG.Add(1)
		go func() { // server killer
			defer killWG.Done()
			for {
				select {
				case <-done:
					return
				case <-time.After(cfg.ServerKillEvery):
				}
				serverMu.Lock()
				srvProc.kill()
				rep.ServerKills++
				time.Sleep(50 * time.Millisecond)
				srvProc.start(cfg.Bin)
				serverMu.Unlock()
			}
		}()
	}

	deadline := time.Now().Add(cfg.Timeout) // creating runs on a slow disk must not eat the budget
	var st server.Stats
	lastReport := time.Now()
	for time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
		if time.Since(lastReport) >= 10*time.Second {
			logf("  %3.0fs: %d of %d runs finished, %d worker kills", time.Since(start).Seconds(), st.Completed+st.Failed, cfg.Runs, workerKills.Load())
			lastReport = time.Now()
		}
		serverMu.Lock()
		s, err := cl.Stats()
		serverMu.Unlock()
		if err != nil {
			continue
		}
		st = s
		if st.Completed+st.Failed == cfg.Runs {
			break
		}
	}
	close(done)
	killWG.Wait()
	rep.WorkerKills = int(workerKills.Load())
	sigWG.Wait()
	rep.Seconds = time.Since(start).Seconds()

	serverMu.Lock()
	defer serverMu.Unlock()
	rep.Claims = st.Claims
	rep.ClaimsPerRun = float64(st.Claims) / float64(cfg.Runs)
	for i := 0; i < cfg.Runs; i++ {
		v, err := cl.Get(runID(i))
		switch {
		case err != nil || v.Status == "running":
			rep.Unfinished++
		case v.Status == "failed":
			rep.Failed++
			rep.Failures = append(rep.Failures, fmt.Sprintf("%s failed: %s", v.ID, v.Error))
		default:
			rep.Completed++
			if !cfg.NoIdempotency && string(v.Result) != ref[v.ID] {
				rep.ResultMismatch++
				if rep.ResultMismatch <= 3 {
					rep.Failures = append(rep.Failures, fmt.Sprintf("%s result differs from reference:\n  got  %s\n  want %s", v.ID, v.Result, ref[v.ID]))
				}
			}
		}
	}
	rep.Effects = eff.Stats()
	rep.ExpectedEffects = 2 * cfg.Runs
	rep.Pass = rep.Completed == cfg.Runs && rep.ResultMismatch == 0 && rep.Effects.Duplicates == 0 &&
		rep.Effects.Performed == rep.ExpectedEffects
	return rep, nil
}

func (r *Report) JSON() string {
	b, _ := json.MarshalIndent(r, "", "  ")
	return string(b)
}
