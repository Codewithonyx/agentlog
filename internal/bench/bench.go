// Package bench measures what durability costs per workflow step.
//
// Each step's code does nothing, so the measured time is pure overhead:
// one HTTP round trip to the server, one log append, and (in "always" mode)
// waiting for an fsync before the server acknowledges.
//
// Every configuration runs for a fixed time rather than a fixed number of
// steps, so a slow disk does not make the benchmark take forever, and the
// configurations are run in alternating rounds so that drift in the disk's
// speed (other programs, caches filling, antivirus) hits all of them alike.
package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Codewithonyx/agentlog/internal/client"
	"github.com/Codewithonyx/agentlog/internal/server"
	"github.com/Codewithonyx/agentlog/internal/wal"
	"github.com/Codewithonyx/agentlog/worker"
	"github.com/Codewithonyx/agentlog/workflow"
)

type Config struct {
	Sync        string `json:"sync"`
	GroupCommit bool   `json:"group_commit"`
	Concurrency int    `json:"concurrency"`
}

func (c Config) Label() string {
	if c.Sync != "always" {
		return "no fsync (OS cache)"
	}
	if c.GroupCommit {
		return "fsync, group commit"
	}
	return "fsync, one per write"
}

type Result struct {
	Config
	Round       int     `json:"round"`
	SyncDelayMs int64   `json:"sync_delay_ms,omitempty"`
	Seconds     float64 `json:"seconds"`
	Steps       int     `json:"steps"`
	StepsPerSec float64 `json:"steps_per_sec"`
	P50Ms       float64 `json:"p50_ms"`
	P99Ms       float64 `json:"p99_ms"`
	Records     int64   `json:"records_written"`
	Syncs       int64   `json:"fsyncs"`
}

func (r Result) RecordsPerSync() float64 {
	if r.Syncs == 0 {
		return 0
	}
	return float64(r.Records) / float64(r.Syncs)
}

// Run measures one configuration for duration d.
func Run(dir string, cfg Config, syncDelay time.Duration, d time.Duration, round int) (Result, error) {
	mode, err := wal.ParseSyncMode(cfg.Sync)
	if err != nil {
		return Result{}, err
	}
	path := filepath.Join(dir, fmt.Sprintf("bench-%s-%v-%d-r%d.log", cfg.Sync, cfg.GroupCommit, cfg.Concurrency, round))
	srv, err := server.Open(server.Config{LogPath: path, Sync: mode, NoGroupCommit: !cfg.GroupCommit, SyncDelay: syncDelay})
	if err != nil {
		return Result{}, err
	}
	defer srv.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return Result{}, err
	}
	hs := &http.Server{Handler: srv.Handler()}
	go hs.Serve(ln)
	defer hs.Close()
	cl := client.New("http://" + ln.Addr().String())

	var (
		mu       sync.Mutex
		lat      []time.Duration
		stop     atomic.Bool
		finished sync.WaitGroup
	)
	steps := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		defer finished.Done()
		n := 0
		for !stop.Load() {
			t0 := time.Now()
			workflow.Step(c, fmt.Sprintf("s%d", n), func(workflow.Activity) (int, error) { return n, nil })
			el := time.Since(t0)
			if !stop.Load() {
				mu.Lock()
				lat = append(lat, el)
				mu.Unlock()
			}
			n++
		}
		return n, nil
	}
	finished.Add(cfg.Concurrency)
	for i := 0; i < cfg.Concurrency; i++ {
		if err := cl.Create(fmt.Sprintf("b%d", i), "steps", nil); err != nil {
			return Result{}, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &worker.Worker{ID: "bench", Client: cl, Concurrency: cfg.Concurrency, Poll: time.Millisecond,
		Heartbeat: time.Second, Registry: map[string]workflow.Func{"steps": steps}}
	go w.Run(ctx)

	// Measure the middle of the run: skip a short warm-up while workers claim.
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	lat = lat[:0]
	mu.Unlock()
	st0 := srv.Stats()
	start := time.Now()
	time.Sleep(d)
	stop.Store(true)
	elapsed := time.Since(start)
	mu.Lock()
	got := append([]time.Duration(nil), lat...)
	mu.Unlock()
	st1 := srv.Stats()
	finished.Wait() // let every run finish its current step and complete

	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	pct := func(p float64) float64 {
		if len(got) == 0 {
			return 0
		}
		return float64(got[int(p*float64(len(got)-1))].Microseconds()) / 1000
	}
	return Result{Config: cfg, Round: round, SyncDelayMs: syncDelay.Milliseconds(), Seconds: elapsed.Seconds(),
		Steps: len(got), StepsPerSec: float64(len(got)) / elapsed.Seconds(), P50Ms: pct(0.50), P99Ms: pct(0.99),
		Records: st1.Records - st0.Records, Syncs: st1.Syncs - st0.Syncs}, nil
}

// Median picks, for each configuration, the round with the median throughput.
func Median(results []Result) []Result {
	by := map[Config][]Result{}
	var order []Config
	for _, r := range results {
		if _, ok := by[r.Config]; !ok {
			order = append(order, r.Config)
		}
		by[r.Config] = append(by[r.Config], r)
	}
	var out []Result
	for _, c := range order {
		rs := by[c]
		sort.Slice(rs, func(i, j int) bool { return rs[i].StepsPerSec < rs[j].StepsPerSec })
		out = append(out, rs[len(rs)/2])
	}
	return out
}
