// Package server holds every workflow run's history and hands runs to workers.
//
// It is a replicated-state-machine in waiting: every change is a Command that
// is first appended to the durable log, then applied to in-memory State.
// On restart the log is replayed through the same Apply, rebuilding exactly the
// same State. Milestone 2 replicates this command log with Raft without changing
// Apply at all.
package server

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Event is one recorded step of a run's history.
type Event struct {
	Seq     int             `json:"seq"`
	Type    string          `json:"type"` // "step" | "timer" | "signal"
	Name    string          `json:"name"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   string          `json:"error,omitempty"`
	FireAt  int64           `json:"fire_at,omitempty"` // timers: unix ms
	Payload json.RawMessage `json:"payload,omitempty"` // signals
}

type Signal struct {
	Name    string          `json:"name"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type Run struct {
	ID         string          `json:"id"`
	Workflow   string          `json:"workflow"`
	Input      json.RawMessage `json:"input"`
	Status     string          `json:"status"` // running | completed | failed
	Events     []Event         `json:"events"`
	Epoch      int64           `json:"epoch"`       // bumped on every claim: the fencing token
	Worker     string          `json:"worker"`      // current lease holder
	LeaseUntil int64           `json:"lease_until"` // unix ms
	WakeAt     int64           `json:"wake_at"`     // parked until (unix ms), 0 = now
	WaitSignal string          `json:"wait_signal"` // parked until this signal arrives
	Pending    []Signal        `json:"pending"`     // signals received but not yet consumed
	Result     json.RawMessage `json:"result,omitempty"`
	Error      string          `json:"error,omitempty"`
	Claims     int             `json:"claims"` // how many times a worker took this run
}

// Command is the unit written to the log. Only the fields its Op needs are set.
type Command struct {
	Op         string          `json:"op"`
	RunID      string          `json:"run"`
	Workflow   string          `json:"wf,omitempty"`
	Input      json.RawMessage `json:"in,omitempty"`
	Worker     string          `json:"w,omitempty"`
	Epoch      int64           `json:"ep,omitempty"`
	LeaseUntil int64           `json:"lu,omitempty"`
	Event      *Event          `json:"ev,omitempty"`
	WakeAt     int64           `json:"wake,omitempty"`
	WaitSignal string          `json:"ws,omitempty"`
	Signal     *Signal         `json:"sig,omitempty"`
	Result     json.RawMessage `json:"res,omitempty"`
	Error      string          `json:"err,omitempty"`
}

var (
	ErrNoRun    = errors.New("no such run")
	ErrFenced   = errors.New("fenced: another worker owns this run now")
	ErrSeq      = errors.New("event out of order")
	ErrFinished = errors.New("run already finished")
)

type State struct {
	Runs  map[string]*Run
	Order []string // creation order, for fair claiming
	next  int      // where the next claim scan starts
}

func NewState() *State { return &State{Runs: map[string]*Run{}} }

// Validate checks a command against the current state WITHOUT changing it.
// Only valid commands are logged, so Apply never fails on replay.
func (s *State) Validate(c *Command) error {
	if c.Op == "create" {
		return nil // creating an existing run is a no-op (idempotent)
	}
	r, ok := s.Runs[c.RunID]
	if !ok {
		return ErrNoRun
	}
	switch c.Op {
	case "signal":
		if r.Status != "running" {
			return ErrFinished
		}
		return nil
	case "claim":
		return nil
	}
	if r.Status != "running" {
		return ErrFinished
	}
	if c.Epoch != r.Epoch {
		return ErrFenced
	}
	switch c.Op {
	case "event":
		if c.Event == nil || c.Event.Seq != len(r.Events) {
			return fmt.Errorf("%w: got seq %v, history has %d", ErrSeq, seqOf(c.Event), len(r.Events))
		}
	case "consume":
		if c.Event == nil || c.Event.Seq != len(r.Events) {
			return ErrSeq
		}
		if indexOfSignal(r.Pending, c.Event.Name) < 0 {
			return errors.New("no pending signal with that name")
		}
	case "heartbeat", "park", "complete":
	default:
		return fmt.Errorf("unknown op %q", c.Op)
	}
	return nil
}

func seqOf(e *Event) any {
	if e == nil {
		return "none"
	}
	return e.Seq
}

// Apply changes the state. It must be deterministic: replaying the same
// commands from the log always produces the same state.
func (s *State) Apply(c *Command) {
	if c.Op == "create" {
		if _, exists := s.Runs[c.RunID]; exists {
			return
		}
		s.Runs[c.RunID] = &Run{ID: c.RunID, Workflow: c.Workflow, Input: c.Input, Status: "running"}
		s.Order = append(s.Order, c.RunID)
		return
	}
	r := s.Runs[c.RunID]
	switch c.Op {
	case "claim":
		r.Epoch = c.Epoch
		r.Worker = c.Worker
		r.LeaseUntil = c.LeaseUntil
		// A claim ends the park: whatever the run waited for has happened.
		// Forgetting WaitSignal here left a run that consumed its signal and
		// then lost its worker waiting forever for a signal already used.
		r.WakeAt = 0
		r.WaitSignal = ""
		r.Claims++
	case "heartbeat":
		if r.Worker != "" { // a late heartbeat must not put a lease on a parked run
			r.LeaseUntil = c.LeaseUntil
		}
	case "event":
		r.Events = append(r.Events, *c.Event)
	case "consume":
		i := indexOfSignal(r.Pending, c.Event.Name)
		r.Pending = append(r.Pending[:i:i], r.Pending[i+1:]...)
		r.Events = append(r.Events, *c.Event)
	case "park":
		r.WakeAt = c.WakeAt
		r.WaitSignal = c.WaitSignal
		r.LeaseUntil = 0
		r.Worker = ""
	case "complete":
		r.LeaseUntil = 0
		r.Worker = ""
		r.Result = c.Result
		r.Error = c.Error
		if c.Error != "" {
			r.Status = "failed"
		} else {
			r.Status = "completed"
		}
	case "signal":
		r.Pending = append(r.Pending, *c.Signal)
		if r.WaitSignal == c.Signal.Name {
			r.WaitSignal = ""
			r.WakeAt = 0
		}
	}
}

func indexOfSignal(p []Signal, name string) int {
	for i, sg := range p {
		if sg.Name == name {
			return i
		}
	}
	return -1
}

// Runnable reports whether a worker may claim the run at time now (unix ms).
func (r *Run) Runnable(now int64) bool {
	if r.Status != "running" || r.LeaseUntil > now || r.WakeAt > now {
		return false
	}
	if r.WaitSignal != "" && indexOfSignal(r.Pending, r.WaitSignal) < 0 {
		return false
	}
	return true
}

// PickRunnable returns the next claimable run, scanning round-robin so no run starves.
func (s *State) PickRunnable(now int64) *Run {
	n := len(s.Order)
	for i := 0; i < n; i++ {
		id := s.Order[(s.next+i)%n]
		if r := s.Runs[id]; r.Runnable(now) {
			s.next = (s.next + i + 1) % n
			return r
		}
	}
	return nil
}
