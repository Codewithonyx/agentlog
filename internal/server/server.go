package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/Codewithonyx/agentlog/internal/wal"
)

type Config struct {
	LogPath string
	Sync    wal.SyncMode
	Lease   time.Duration    // how long a claim lasts without a heartbeat
	Now     func() time.Time // injectable clock (tests, simulation later)
	// NoGroupCommit holds the server lock through every fsync, so each write
	// pays for its own sync. Only for measuring what group commit buys.
	NoGroupCommit bool
	// SyncDelay models a slower disk (see wal.Log.SyncDelay). Experiments only.
	SyncDelay time.Duration
}

type Server struct {
	mu     sync.Mutex
	cfg    Config
	log    *wal.Log
	state  *State
	broken error // set when a write or fsync fails; the server must be restarted
}

// Open replays the log into a fresh State: after a crash, the server comes back
// with exactly the state it acknowledged before dying.
func Open(cfg Config) (*Server, error) {
	if cfg.Lease == 0 {
		cfg.Lease = 2 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	l, records, err := wal.Open(cfg.LogPath, cfg.Sync)
	if err != nil {
		return nil, err
	}
	l.SyncDelay = cfg.SyncDelay
	st := NewState()
	for _, rec := range records {
		var c Command
		if err := json.Unmarshal(rec, &c); err != nil {
			l.Close()
			return nil, err
		}
		st.Apply(&c)
	}
	return &Server{cfg: cfg, log: l, state: st}, nil
}

func (s *Server) Close() error { return s.log.Close() }

func (s *Server) nowMs() int64 { return s.cfg.Now().UnixMilli() }

// commit is the only way state changes: validate, write to the log, apply.
// Caller holds s.mu. The command is NOT yet durable when commit returns:
// callers go through s.do, which waits for the sync before replying.
//
// Applying before the sync is safe because the log is a prefix: commands are
// written in the same order they are applied, so if the server crashes before
// the sync, this command and every later one are lost together, and none of
// them was acknowledged.
func (s *Server) commit(c *Command) error {
	if s.broken != nil {
		return s.broken
	}
	if err := s.state.Validate(c); err != nil {
		return err
	}
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if _, err := s.log.Write(b); err != nil {
		return err // only "record too large": nothing was buffered
	}
	s.state.Apply(c)
	return nil
}

// do runs f under the lock, then waits until everything written so far is
// durable before returning. Every reply, errors included, therefore reflects
// only state that survives a crash. With group commit the wait happens after
// the lock is released, so other requests keep writing while one fsync runs,
// and the next fsync covers all of them.
func (s *Server) do(f func() error) error {
	s.mu.Lock()
	err := f()
	end := s.log.Size()
	if s.cfg.NoGroupCommit {
		syncErr := s.log.WaitDurable(end)
		s.mu.Unlock()
		return s.afterSync(err, syncErr)
	}
	s.mu.Unlock()
	return s.afterSync(err, s.log.WaitDurable(end))
}

func (s *Server) afterSync(err, syncErr error) error {
	if syncErr != nil {
		s.mu.Lock()
		if s.broken == nil {
			s.broken = syncErr
		}
		s.mu.Unlock()
		return syncErr
	}
	return err
}

// ---- operations (also used directly by tests and the in-process benchmark) ----

type ClaimResult struct {
	RunID    string          `json:"run_id"`
	Workflow string          `json:"workflow"`
	Input    json.RawMessage `json:"input"`
	Epoch    int64           `json:"epoch"`
	History  []Event         `json:"history"`
	Now      int64           `json:"now"`
}

func (s *Server) Create(id, workflow string, input json.RawMessage) error {
	return s.do(func() error {
		return s.commit(&Command{Op: "create", RunID: id, Workflow: workflow, Input: input})
	})
}

// Claim hands out the next runnable run. The reply waits for the claim to be
// durable, and with it every history event before it, so a worker never acts
// on history that a crash could take back.
func (s *Server) Claim(worker string) (*ClaimResult, error) {
	var res *ClaimResult
	err := s.do(func() error {
		now := s.nowMs()
		r := s.state.PickRunnable(now)
		if r == nil {
			return nil
		}
		c := &Command{Op: "claim", RunID: r.ID, Worker: worker, Epoch: r.Epoch + 1,
			LeaseUntil: now + s.cfg.Lease.Milliseconds()}
		if err := s.commit(c); err != nil {
			return err
		}
		hist := append([]Event(nil), r.Events...)
		res = &ClaimResult{RunID: r.ID, Workflow: r.Workflow, Input: r.Input, Epoch: r.Epoch, History: hist, Now: now}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// Heartbeat extends a lease. It is written to the log but the reply does NOT
// wait for an fsync: the record becomes durable with the next sync someone else
// triggers. Leases decide liveness (when a run may be taken over), not safety:
// fencing epochs stop a stale worker. So if a crash loses the latest heartbeat,
// the worst case is that a live worker's run is taken over and replayed.
//
// History: syncing every heartbeat stalled the chaos test on a laptop disk
// (~29 ms per sync), because 16 runs heartbeating twice a second used most of
// the sync budget. Keeping heartbeats out of the log entirely was tried next and
// was worse: after a restart every lease had to be re-granted, and a server
// restarting more often than the lease length never released dead workers' runs.
func (s *Server) Heartbeat(runID string, epoch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commit(&Command{Op: "heartbeat", RunID: runID, Epoch: epoch,
		LeaseUntil: s.nowMs() + s.cfg.Lease.Milliseconds()})
}

// AppendEvent records a step result. For timers the server, not the worker,
// decides the fire time, so worker clock skew cannot shorten a sleep.
func (s *Server) AppendEvent(runID string, epoch int64, ev Event, durationMs int64) (Event, error) {
	err := s.do(func() error {
		if ev.Type == "timer" {
			ev.FireAt = s.nowMs() + durationMs
		}
		return s.commit(&Command{Op: "event", RunID: runID, Epoch: epoch, Event: &ev})
	})
	return ev, err
}

// ConsumeSignal atomically takes a pending signal and records it in the history.
// ok=false means no such signal has arrived yet.
func (s *Server) ConsumeSignal(runID string, epoch int64, seq int, name string) (Event, bool, error) {
	var ev Event
	var ok bool
	err := s.do(func() error {
		r, exists := s.state.Runs[runID]
		if !exists {
			return ErrNoRun
		}
		if r.Epoch != epoch {
			return ErrFenced
		}
		i := indexOfSignal(r.Pending, name)
		if i < 0 {
			return nil
		}
		ev = Event{Seq: seq, Type: "signal", Name: name, Payload: r.Pending[i].Payload}
		if err := s.commit(&Command{Op: "consume", RunID: runID, Epoch: epoch, Event: &ev}); err != nil {
			return err
		}
		ok = true
		return nil
	})
	if err != nil || !ok {
		return Event{}, false, err
	}
	return ev, true, nil
}

func (s *Server) Park(runID string, epoch int64, wakeAt int64, waitSignal string) error {
	return s.do(func() error {
		return s.commit(&Command{Op: "park", RunID: runID, Epoch: epoch, WakeAt: wakeAt, WaitSignal: waitSignal})
	})
}

func (s *Server) Complete(runID string, epoch int64, result json.RawMessage, errMsg string) error {
	return s.do(func() error {
		return s.commit(&Command{Op: "complete", RunID: runID, Epoch: epoch, Result: result, Error: errMsg})
	})
}

func (s *Server) Signal(runID, name string, payload json.RawMessage) error {
	return s.do(func() error {
		return s.commit(&Command{Op: "signal", RunID: runID, Signal: &Signal{Name: name, Payload: payload}})
	})
}

type RunView struct {
	ID       string          `json:"id"`
	Status   string          `json:"status"`
	Result   json.RawMessage `json:"result,omitempty"`
	Error    string          `json:"error,omitempty"`
	Events   int             `json:"events"`
	Claims   int             `json:"claims"`
	Epoch    int64           `json:"epoch"`
	Workflow string          `json:"workflow"`
}

// Get waits for pending writes to be durable, so it never reports a result
// that a crash could still undo.
func (s *Server) Get(runID string) (RunView, error) {
	var v RunView
	err := s.do(func() error {
		r, ok := s.state.Runs[runID]
		if !ok {
			return ErrNoRun
		}
		v = RunView{ID: r.ID, Status: r.Status, Result: r.Result, Error: r.Error,
			Events: len(r.Events), Claims: r.Claims, Epoch: r.Epoch, Workflow: r.Workflow}
		return nil
	})
	return v, err
}

type Stats struct {
	Runs      int   `json:"runs"`
	Running   int   `json:"running"`
	Completed int   `json:"completed"`
	Failed    int   `json:"failed"`
	Claims    int   `json:"claims"`
	Events    int   `json:"events"`
	LogBytes  int64 `json:"log_bytes"`
	Records   int64 `json:"records_written"` // by this process, since it started
	Syncs     int64 `json:"syncs"`           // fsyncs issued by this process
}

// Stats is a monitoring snapshot: it does not wait for durability, so it can
// count writes whose sync is still in progress.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Stats{Runs: len(s.state.Runs), LogBytes: s.log.Size(), Records: s.log.Records(), Syncs: s.log.Syncs()}
	for _, r := range s.state.Runs {
		switch r.Status {
		case "running":
			st.Running++
		case "completed":
			st.Completed++
		case "failed":
			st.Failed++
		}
		st.Claims += r.Claims
		st.Events += len(r.Events)
	}
	return st
}

// ---- HTTP ----

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID       string          `json:"id"`
			Workflow string          `json:"workflow"`
			Input    json.RawMessage `json:"input"`
		}
		if !decode(w, r, &req) {
			return
		}
		reply(w, s.Create(req.ID, req.Workflow, req.Input), map[string]string{"id": req.ID})
	})
	mux.HandleFunc("POST /claim", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Worker string `json:"worker"`
		}
		if !decode(w, r, &req) {
			return
		}
		res, err := s.Claim(req.Worker)
		if err == nil && res == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		reply(w, err, res)
	})
	mux.HandleFunc("POST /heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RunID string `json:"run_id"`
			Epoch int64  `json:"epoch"`
		}
		if !decode(w, r, &req) {
			return
		}
		reply(w, s.Heartbeat(req.RunID, req.Epoch), struct{}{})
	})
	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RunID      string `json:"run_id"`
			Epoch      int64  `json:"epoch"`
			Event      Event  `json:"event"`
			DurationMs int64  `json:"duration_ms"`
		}
		if !decode(w, r, &req) {
			return
		}
		ev, err := s.AppendEvent(req.RunID, req.Epoch, req.Event, req.DurationMs)
		reply(w, err, ev)
	})
	mux.HandleFunc("POST /consume", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RunID string `json:"run_id"`
			Epoch int64  `json:"epoch"`
			Seq   int    `json:"seq"`
			Name  string `json:"name"`
		}
		if !decode(w, r, &req) {
			return
		}
		ev, ok, err := s.ConsumeSignal(req.RunID, req.Epoch, req.Seq, req.Name)
		if err == nil && !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		reply(w, err, ev)
	})
	mux.HandleFunc("POST /park", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RunID      string `json:"run_id"`
			Epoch      int64  `json:"epoch"`
			WakeAt     int64  `json:"wake_at"`
			WaitSignal string `json:"wait_signal"`
		}
		if !decode(w, r, &req) {
			return
		}
		reply(w, s.Park(req.RunID, req.Epoch, req.WakeAt, req.WaitSignal), struct{}{})
	})
	mux.HandleFunc("POST /complete", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RunID  string          `json:"run_id"`
			Epoch  int64           `json:"epoch"`
			Result json.RawMessage `json:"result"`
			Error  string          `json:"error"`
		}
		if !decode(w, r, &req) {
			return
		}
		reply(w, s.Complete(req.RunID, req.Epoch, req.Result, req.Error), struct{}{})
	})
	mux.HandleFunc("POST /signal", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RunID   string          `json:"run_id"`
			Name    string          `json:"name"`
			Payload json.RawMessage `json:"payload"`
		}
		if !decode(w, r, &req) {
			return
		}
		reply(w, s.Signal(req.RunID, req.Name, req.Payload), struct{}{})
	})
	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Get(r.PathValue("id"))
		reply(w, err, v)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		reply(w, nil, s.Stats())
	})
	return mux
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

// Error codes the client understands: 404 no run, 409 + code for fencing etc.
func reply(w http.ResponseWriter, err error, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		code, status := "error", http.StatusInternalServerError
		switch {
		case errors.Is(err, ErrNoRun):
			code, status = "no_run", http.StatusNotFound
		case errors.Is(err, ErrFenced):
			code, status = "fenced", http.StatusConflict
		case errors.Is(err, ErrSeq):
			code, status = "seq", http.StatusConflict
		case errors.Is(err, ErrFinished):
			code, status = "finished", http.StatusConflict
		}
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]string{"code": code, "error": err.Error()})
		return
	}
	json.NewEncoder(w).Encode(v)
}
