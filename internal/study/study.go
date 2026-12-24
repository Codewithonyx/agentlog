// Package study measures what a crash costs an LLM agent, and what agentlog
// saves, by running the same agents under the same crashes in three modes:
//
//	agentlog   step results are recorded and replayed; effects carry stable
//	           idempotency keys (the full design)
//	keys-only  stable idempotency keys, but no recorded history: after a crash
//	           the agent starts again and re-generates every step
//	naive      no history and no stable keys: a plain agent loop that is
//	           restarted when it dies
//
// All three use the same job queue and leases, so a crashed run is always
// picked up again; only history and keys differ.
//
// Every LLM request passes through a counting proxy, so tokens are counted
// even when the agent that asked for them was killed before the answer came
// back. Every side effect is logged by the effects service, so the study sees
// exactly what each customer received.
package study

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Codewithonyx/agentlog/examples/llmagent"
	"github.com/Codewithonyx/agentlog/internal/client"
	"github.com/Codewithonyx/agentlog/internal/fakes"
	"github.com/Codewithonyx/agentlog/internal/llm"
	"github.com/Codewithonyx/agentlog/internal/procs"
)

var Modes = []string{"agentlog", "keys-only", "naive"}

type Config struct {
	Bin          string // the agentlog binary (workers and server run as child processes)
	DataDir      string
	LLMURL       string        // inference server; empty runs the built-in fake LLM
	FakePerToken time.Duration // fake LLM speed
	Modes        []string
	KillEvery    []time.Duration // mean time between worker kills; 0 = no crashes
	Runs         int             // agent runs per cell
	Workers      int
	Concurrency  int // runs per worker process at once
	Temperature  float64
	DraftTokens  int
	ThinkSteps   int
	Timeout      time.Duration // per cell
	Seed         int64
	Out          io.Writer
}

// Cell is one mode at one crash rate.
type Cell struct {
	Mode        string  `json:"mode"`
	KillEveryMs int64   `json:"kill_every_ms"`
	Runs        int     `json:"runs"`
	Completed   int     `json:"completed"`
	Failed      int     `json:"failed"`
	Unfinished  int     `json:"unfinished"`
	WorkerKills int     `json:"worker_kills"`
	Seconds     float64 `json:"seconds"`

	// Cost.
	LLMCalls          int     `json:"llm_calls"`
	Tokens            int     `json:"tokens_generated"`
	TokensPerRun      float64 `json:"tokens_per_run"`
	TokensForTheDead  int     `json:"tokens_for_killed_callers"` // generated after the agent that asked had died
	DecisionsSampled  int     `json:"decisions_sampled"`
	DecisionsYes      int     `json:"decisions_yes"`
	RunsDecisionMoved int     `json:"runs_where_decision_was_resampled_differently"`

	// What customers received.
	Emails          int `json:"emails_delivered"`
	Refunds         int `json:"refunds_issued"`
	DuplicateEmails int `json:"duplicate_emails"`
	DuplicateRefund int `json:"duplicate_refunds"`
	Contradictions  int `json:"contradicting_runs"` // an email announced a decision that did not happen, or two emails disagree
	RunsAffected    int `json:"runs_affected"`      // runs with any duplicate or contradiction
}

type Report struct {
	Config struct {
		LLM          string  `json:"llm"`
		Runs         int     `json:"runs_per_cell"`
		Workers      int     `json:"workers"`
		Concurrency  int     `json:"concurrency"`
		Temperature  float64 `json:"temperature"`
		DraftTokens  int     `json:"draft_tokens"`
		ThinkSteps   int     `json:"think_steps"`
		Seed         int64   `json:"seed"`
		FakePerToken float64 `json:"fake_ms_per_token,omitempty"`
	} `json:"config"`
	Cells []Cell `json:"cells"`
}

// ---- the counting proxy ----

type usage struct {
	calls, tokens, dead int
	decisions           []string
}

type proxy struct {
	upstream string
	http     *http.Client
	mu       sync.Mutex
	runs     map[string]*usage
}

func newProxy(upstream string) *proxy {
	return &proxy{upstream: upstream, http: &http.Client{Timeout: 10 * time.Minute}, runs: map[string]*usage{}}
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" || r.URL.Path != "/v1/completions" {
		http.NotFound(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	run := r.Header.Get(llm.RunHeader)
	// The upstream call deliberately does not use r.Context(): if the agent is
	// killed mid-request, a real inference server keeps generating, and those
	// tokens are part of what the crash cost.
	resp, err := p.http.Post(p.upstream+"/v1/completions", "application/json", bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), 502)
		return
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	var parsed llm.Response
	json.Unmarshal(out, &parsed)
	var req llm.Request
	json.Unmarshal(body, &req)
	callerDead := r.Context().Err() != nil

	p.mu.Lock()
	u := p.runs[run]
	if u == nil {
		u = &usage{}
		p.runs[run] = u
	}
	u.calls++
	u.tokens += parsed.Usage.CompletionTokens
	if callerDead {
		u.dead += parsed.Usage.CompletionTokens
	}
	if strings.HasSuffix(req.Prompt, "Answer yes or no.\nAnswer:") && len(parsed.Choices) > 0 {
		u.decisions = append(u.decisions, strings.ToLower(strings.TrimSpace(parsed.Choices[0].Text)))
	}
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	w.Write(out)
}

// ---- running the study ----

func runID(i int) string { return fmt.Sprintf("run-%04d", i) }

func Run(cfg Config) (*Report, error) {
	rep := &Report{}
	rep.Config.Runs, rep.Config.Workers, rep.Config.Concurrency = cfg.Runs, cfg.Workers, cfg.Concurrency
	rep.Config.Temperature, rep.Config.DraftTokens, rep.Config.Seed = cfg.Temperature, cfg.DraftTokens, cfg.Seed
	rep.Config.ThinkSteps = cfg.ThinkSteps
	logf := func(f string, a ...any) {
		if cfg.Out != nil {
			fmt.Fprintf(cfg.Out, f+"\n", a...)
		}
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	upstream := cfg.LLMURL
	if upstream == "" {
		fake := fakes.NewFakeLLM(cfg.FakePerToken, cfg.Seed)
		url, stop, err := procs.Listen(fake.Handler())
		if err != nil {
			return nil, err
		}
		defer stop()
		upstream = url
		rep.Config.LLM = "fake"
		rep.Config.FakePerToken = float64(cfg.FakePerToken.Microseconds()) / 1000
	} else {
		rep.Config.LLM = cfg.LLMURL
	}
	for _, k := range cfg.KillEvery {
		for _, m := range cfg.Modes {
			logf("%s, kill every %v: %d runs ...", m, k, cfg.Runs)
			c, err := runCell(cfg, upstream, m, k, logf)
			if err != nil {
				return rep, fmt.Errorf("%s/%v: %w", m, k, err)
			}
			logf("  done in %.0fs: %d/%d completed, %d kills, %.0f tokens/run, %d runs affected",
				c.Seconds, c.Completed, c.Runs, c.WorkerKills, c.TokensPerRun, c.RunsAffected)
			rep.Cells = append(rep.Cells, c)
		}
	}
	return rep, nil
}

func runCell(cfg Config, upstream, mode string, killEvery time.Duration, logf func(string, ...any)) (Cell, error) {
	c := Cell{Mode: mode, KillEveryMs: killEvery.Milliseconds(), Runs: cfg.Runs}
	// A dead model server makes every run fail at its first step in a fraction
	// of a second, which would otherwise be recorded as a result. Check first.
	if err := llmHealthy(upstream); err != nil {
		return c, err
	}
	dir := filepath.Join(cfg.DataDir, fmt.Sprintf("%s-%v", mode, killEvery))
	os.RemoveAll(dir)
	os.MkdirAll(dir, 0o755)

	eff := fakes.NewEffects()
	effURL, stopEff, err := procs.Listen(eff.Handler())
	if err != nil {
		return c, err
	}
	defer stopEff()
	px := newProxy(upstream)
	llmURL, stopPx, err := procs.Listen(px)
	if err != nil {
		return c, err
	}
	defer stopPx()

	addr, err := procs.FreePort()
	if err != nil {
		return c, err
	}
	srv := &procs.Proc{Log: filepath.Join(dir, "server.out"),
		Args: []string{"server", "--addr", addr, "--log", filepath.Join(dir, "history.log"), "--sync", "always"}}
	if err := srv.Start(cfg.Bin); err != nil {
		return c, err
	}
	defer srv.Kill()
	serverURL := "http://" + addr
	workers := make([]*procs.Proc, cfg.Workers)
	for i := range workers {
		workers[i] = &procs.Proc{Log: filepath.Join(dir, fmt.Sprintf("worker%d.out", i)), Args: []string{
			"worker", "--server", serverURL, "--id", fmt.Sprintf("w%d", i), "--concurrency", fmt.Sprint(cfg.Concurrency),
			"--agent", "llm", "--mode", mode, "--llm", llmURL, "--effects", effURL,
			"--temperature", fmt.Sprint(cfg.Temperature), "--draft-tokens", fmt.Sprint(cfg.DraftTokens),
			"--think-steps", fmt.Sprint(cfg.ThinkSteps)}}
		if err := workers[i].Start(cfg.Bin); err != nil {
			return c, err
		}
	}
	defer func() {
		for _, w := range workers {
			w.Kill()
		}
	}()

	cl := client.New(serverURL)
	for i, t := range llmagent.Tickets(cfg.Runs) {
		if err := cl.Create(runID(i), llmagent.Name, t); err != nil {
			return c, fmt.Errorf("create: %w", err)
		}
	}
	start := time.Now()

	var kills atomic.Int64
	done := make(chan struct{})
	var killWG sync.WaitGroup
	if killEvery > 0 {
		rng := rand.New(rand.NewSource(cfg.Seed))
		killWG.Add(1)
		go func() {
			defer killWG.Done()
			for {
				select {
				case <-done:
					return
				case <-time.After(time.Duration(rng.ExpFloat64() * float64(killEvery))):
				}
				w := workers[rng.Intn(len(workers))]
				w.Kill()
				kills.Add(1)
				w.Start(cfg.Bin)
			}
		}()
	}

	deadline := time.Now().Add(cfg.Timeout)
	last := time.Now()
	finished := 0
	for time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
		st, err := cl.Stats()
		if err != nil {
			continue
		}
		finished = st.Completed + st.Failed
		if finished == cfg.Runs {
			break
		}
		if time.Since(last) >= 15*time.Second {
			logf("  %3.0fs: %d of %d finished, %d kills", time.Since(start).Seconds(), finished, cfg.Runs, kills.Load())
			last = time.Now()
		}
	}
	close(done)
	killWG.Wait()
	c.Seconds = time.Since(start).Seconds()
	c.WorkerKills = int(kills.Load())
	for _, w := range workers {
		w.Kill() // stop generating before counting
	}
	time.Sleep(200 * time.Millisecond)

	for i := 0; i < cfg.Runs; i++ {
		v, err := cl.Get(runID(i))
		switch {
		case err != nil || v.Status == "running":
			c.Unfinished++
		case v.Status == "completed":
			c.Completed++
		default:
			c.Failed++
		}
	}

	// What each customer received.
	o := Judge(eff.Log())
	c.Emails, c.Refunds, c.DuplicateEmails, c.DuplicateRefund = o.Emails, o.Refunds, o.DuplicateEmails, o.DuplicateRefunds
	c.Contradictions, c.RunsAffected = o.Contradictions, o.RunsAffected

	// What it cost.
	px.mu.Lock()
	ids := make([]string, 0, len(px.runs))
	for id := range px.runs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		u := px.runs[id]
		c.LLMCalls += u.calls
		c.Tokens += u.tokens
		c.TokensForTheDead += u.dead
		c.DecisionsSampled += len(u.decisions)
		for _, d := range u.decisions {
			if strings.HasPrefix(d, "yes") {
				c.DecisionsYes++
			}
		}
		for _, d := range u.decisions[min(1, len(u.decisions)):] {
			if d != u.decisions[0] {
				c.RunsDecisionMoved++
				break
			}
		}
	}
	px.mu.Unlock()
	if c.Failed == c.Runs && c.LLMCalls == 0 {
		return c, fmt.Errorf("all %d runs failed without one LLM answer: the model server stopped responding (last lines of %s):\n%s",
			c.Runs, workers[0].Log, tail(workers[0].Log, 5))
	}
	if c.Completed > 0 {
		c.TokensPerRun = float64(c.Tokens) / float64(c.Completed+c.Unfinished+c.Failed)
	}
	return c, nil
}

// Table renders the report as a plain-text table.
func (r *Report) Table() string {
	var b strings.Builder
	base := map[string]float64{} // crash-free tokens per run, per mode
	for _, c := range r.Cells {
		if c.KillEveryMs == 0 {
			base[c.Mode] = c.TokensPerRun
		}
	}
	fmt.Fprintf(&b, "%-10s %9s %6s %7s %10s %8s %9s %8s %8s %8s\n",
		"mode", "kill_every", "done", "kills", "tokens/run", "vs_none", "dead_tok", "dup_mail", "contra", "affected")
	for _, c := range r.Cells {
		ke := "none"
		if c.KillEveryMs > 0 {
			ke = (time.Duration(c.KillEveryMs) * time.Millisecond).String()
		}
		vs := "-"
		if b0 := base[c.Mode]; b0 > 0 {
			vs = fmt.Sprintf("%.2fx", c.TokensPerRun/b0)
		}
		fmt.Fprintf(&b, "%-10s %9s %3d/%-3d %6d %10.0f %8s %9d %8d %8d %5d/%d\n",
			c.Mode, ke, c.Completed, c.Runs, c.WorkerKills, c.TokensPerRun, vs, c.TokensForTheDead,
			c.DuplicateEmails, c.Contradictions, c.RunsAffected, c.Runs)
	}
	return b.String()
}

// Outcome summarises what customers received, judged only from the effects
// that actually happened (never from what the agent believes it did).
type Outcome struct {
	Emails, Refunds                   int
	DuplicateEmails, DuplicateRefunds int
	Contradictions                    int // runs where an email announced a decision that did not happen, or emails disagree
	RunsAffected                      int // runs with any duplicate or contradiction
}

func Judge(log []fakes.Performed) Outcome {
	type seen struct {
		emails    []bool // the decision each delivered email announced
		refunds   int
		malformed bool
	}
	per := map[string]*seen{}
	for _, p := range log {
		s := per[p.RunID]
		if s == nil {
			s = &seen{}
			per[p.RunID] = s
		}
		switch p.Kind {
		case "email":
			d, ok := llmagent.EmailDecision(p.Body)
			s.malformed = s.malformed || !ok
			s.emails = append(s.emails, d)
		case "refund":
			s.refunds++
		}
	}
	var o Outcome
	for _, s := range per {
		o.Emails += len(s.emails)
		o.Refunds += s.refunds
		dupE, dupR := max(0, len(s.emails)-1), max(0, s.refunds-1)
		o.DuplicateEmails += dupE
		o.DuplicateRefunds += dupR
		contradiction := s.malformed
		for _, announced := range s.emails {
			// "approved" with no refund, or "declined" and refunded anyway.
			// Two emails that disagree always trip this: one of them is wrong.
			if announced != (s.refunds > 0) {
				contradiction = true
			}
		}
		if contradiction {
			o.Contradictions++
		}
		if dupE > 0 || dupR > 0 || contradiction {
			o.RunsAffected++
		}
	}
	return o
}

func llmHealthy(url string) error {
	cl := &http.Client{Timeout: 10 * time.Second}
	resp, err := cl.Get(url + "/health")
	if err != nil {
		return fmt.Errorf("model server at %s is not answering: %w", url, err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("model server at %s answered /health with status %d", url, resp.StatusCode)
	}
	return nil
}

func tail(path string, n int) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return err.Error()
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
