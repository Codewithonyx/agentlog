// Package workflow is the SDK for writing durable workflows (agents).
//
// A workflow is ordinary Go code. Every interaction with the outside world goes
// through Step, Sleep or WaitSignal, and each one's outcome is recorded in the
// run's history on the server. If the worker dies, another worker re-runs the
// same function from the top: recorded steps return their saved results instead
// of executing again, so the run continues exactly where it stopped.
//
// Exactly-once, precisely: a step's code may execute more than once (a worker
// can die after the step ran but before its result was recorded). What happens
// exactly once is the step's EFFECT, because every execution of the same step
// carries the same idempotency key, and the receiving service deduplicates on it.
// This is at-least-once execution plus idempotent receivers: the only honest way
// to get exactly-once effects across process crashes.
package workflow

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Codewithonyx/agentlog/internal/server"
)

// Backend is the part of the history server the SDK needs.
type Backend interface {
	AppendEvent(runID string, epoch int64, ev server.Event, durationMs int64) (server.Event, error)
	ConsumeSignal(runID string, epoch int64, seq int, name string) (server.Event, bool, error)
}

// Func is a workflow: deterministic code whose side effects all go through Step.
type Func func(c *Context, input json.RawMessage) (any, error)

// Activity is passed to a step's code.
type Activity struct {
	RunID   string
	Seq     int
	Attempt int
	// Key is the same on every execution of this step in this run. Send it to
	// any service that has side effects so it can drop duplicates.
	Key string
}

type Options struct {
	// BeforeRecord runs after a step's code finished and before its result is
	// recorded: the window where a crash makes the step run twice. The chaos
	// test widens it to make that race observable.
	BeforeRecord func()
	// DisableIdempotencyKeys gives every attempt a fresh random key, so
	// receivers cannot deduplicate. Used only as an ablation.
	DisableIdempotencyKeys bool
	// NoHistory turns recording off: steps are not saved, and after a crash
	// the workflow starts again from the top and re-executes every step. Used
	// only as a baseline in the crash-cost study (what an agent loop without a
	// durable log does). Sleep and WaitSignal are not available in this mode.
	NoHistory bool
}

type Context struct {
	runID   string
	epoch   int64
	history []server.Event
	cursor  int
	backend Backend
	now     int64 // server time at claim (unix ms)
	opts    Options
}

func NewContext(runID string, epoch int64, history []server.Event, now int64, b Backend, opts Options) *Context {
	if opts.NoHistory {
		history = nil
	}
	return &Context{runID: runID, epoch: epoch, history: history, now: now, backend: b, opts: opts}
}

func (c *Context) RunID() string { return c.runID }

// Replaying reports whether the code is re-running already recorded history.
// Useful for logging; workflow logic must not depend on it.
func (c *Context) Replaying() bool { return c.cursor < len(c.history) }

// ---- control flow signals (panics recovered by Execute) ----

type park struct {
	wakeAt     int64
	waitSignal string
}

type abort struct{ err error }

// NondeterminismError means the code asked for a different step than the one
// recorded at this position: the workflow code changed or depends on something
// non-deterministic (time, randomness, map order) outside a Step.
type NondeterminismError struct {
	Seq            int
	Recorded, Want string
}

func (e *NondeterminismError) Error() string {
	return fmt.Sprintf("nondeterminism at step %d: history has %q, code asked for %q", e.Seq, e.Recorded, e.Want)
}

// StepError is a step that failed after all its attempts. It is recorded, so on
// replay the workflow sees the same failure.
type StepError struct{ Msg string }

func (e *StepError) Error() string { return e.Msg }

type StepOptions struct {
	MaxAttempts int
	Backoff     time.Duration
}

// ---- the three primitives ----

// Step runs fn at most until it succeeds or MaxAttempts is reached, records the
// outcome, and returns it. On replay it returns the recorded outcome without
// running fn.
func Step[T any](c *Context, name string, fn func(a Activity) (T, error), opt ...StepOptions) (T, error) {
	var zero T
	seq := c.next("step", name)
	if ev, ok := c.recorded(seq); ok {
		if ev.Error != "" {
			return zero, &StepError{Msg: ev.Error}
		}
		var out T
		if err := json.Unmarshal(ev.Result, &out); err != nil {
			panic(abort{fmt.Errorf("decode recorded step %q: %w", name, err)})
		}
		return out, nil
	}

	o := StepOptions{MaxAttempts: 3, Backoff: 20 * time.Millisecond}
	if len(opt) > 0 {
		o = opt[0]
	}
	var out T
	var err error
	for attempt := 1; attempt <= o.MaxAttempts; attempt++ {
		out, err = fn(c.activity(seq, attempt))
		if err == nil {
			break
		}
		if attempt < o.MaxAttempts {
			time.Sleep(o.Backoff * time.Duration(attempt))
		}
	}
	if c.opts.NoHistory {
		if err != nil {
			return zero, &StepError{Msg: err.Error()}
		}
		return out, nil
	}
	if c.opts.BeforeRecord != nil {
		c.opts.BeforeRecord()
	}
	ev := server.Event{Seq: seq, Type: "step", Name: name}
	if err != nil {
		ev.Error = err.Error()
	} else if ev.Result, err = json.Marshal(out); err != nil {
		panic(abort{fmt.Errorf("encode step %q result: %w", name, err)})
	}
	c.record(ev, 0)
	if ev.Error != "" {
		return zero, &StepError{Msg: ev.Error}
	}
	// Return the value decoded from what was recorded, so the first run and
	// every replay see exactly the same value (JSON can change types, e.g. ints
	// inside map[string]any become float64).
	var fromRecord T
	if err := json.Unmarshal(ev.Result, &fromRecord); err != nil {
		panic(abort{err})
	}
	return fromRecord, nil
}

// Sleep is a durable timer: the run is parked and no worker holds it while it
// waits. The server decides the wake-up time.
func Sleep(c *Context, name string, d time.Duration) {
	if c.opts.NoHistory {
		panic(abort{errors.New("Sleep needs history; not available with NoHistory")})
	}
	seq := c.next("timer", name)
	ev, ok := c.recorded(seq)
	if !ok {
		ev = c.record(server.Event{Seq: seq, Type: "timer", Name: name}, d.Milliseconds())
		if d > 0 {
			panic(park{wakeAt: ev.FireAt})
		}
		return
	}
	if c.now < ev.FireAt {
		panic(park{wakeAt: ev.FireAt})
	}
}

// WaitSignal blocks the run (durably) until a signal with this name arrives,
// for example a human approving an action, and returns its payload.
func WaitSignal(c *Context, name string) json.RawMessage {
	if c.opts.NoHistory {
		panic(abort{errors.New("WaitSignal needs history; not available with NoHistory")})
	}
	seq := c.next("signal", name)
	if ev, ok := c.recorded(seq); ok {
		return ev.Payload
	}
	ev, ok, err := c.backend.ConsumeSignal(c.runID, c.epoch, seq, name)
	if err != nil {
		panic(abort{err})
	}
	if !ok {
		panic(park{waitSignal: name})
	}
	c.history = append(c.history, ev)
	return ev.Payload
}

// ---- internals ----

// next returns the sequence number for the next primitive and checks the
// recorded history agrees about what happens there.
func (c *Context) next(typ, name string) int {
	seq := c.cursor
	c.cursor++
	if seq < len(c.history) {
		ev := c.history[seq]
		if ev.Type != typ || ev.Name != name {
			panic(&NondeterminismError{Seq: seq, Recorded: ev.Type + ":" + ev.Name, Want: typ + ":" + name})
		}
	}
	return seq
}

func (c *Context) recorded(seq int) (server.Event, bool) {
	if seq < len(c.history) {
		return c.history[seq], true
	}
	return server.Event{}, false
}

func (c *Context) record(ev server.Event, durationMs int64) server.Event {
	saved, err := c.backend.AppendEvent(c.runID, c.epoch, ev, durationMs)
	if err != nil {
		// Fenced, out of order, or the server is unreachable: stop. If this
		// worker still owns the run, its lease expires and a replay resumes it.
		panic(abort{err})
	}
	c.history = append(c.history, saved)
	return saved
}

func (c *Context) activity(seq, attempt int) Activity {
	key := fmt.Sprintf("%s/%d", c.runID, seq)
	if c.opts.DisableIdempotencyKeys {
		var b [8]byte
		rand.Read(b[:])
		key += "#" + hex.EncodeToString(b[:])
	}
	return Activity{RunID: c.runID, Seq: seq, Attempt: attempt, Key: key}
}

// ---- running a workflow ----

type Outcome int

const (
	Completed Outcome = iota
	Failed
	Parked
	Aborted
)

type Result struct {
	Outcome    Outcome
	Value      json.RawMessage // Completed
	Err        string          // Failed
	WakeAt     int64           // Parked
	WaitSignal string          // Parked
	Abort      error           // Aborted
	Steps      int             // primitives reached this execution
	Replayed   int             // of which came from history
}

// Execute runs fn against c until it completes, fails, parks or aborts.
func Execute(fn Func, c *Context, input json.RawMessage) (res Result) {
	replayable := len(c.history)
	defer func() {
		res.Steps = c.cursor
		res.Replayed = min(c.cursor, replayable)
		if p := recover(); p != nil {
			switch v := p.(type) {
			case park:
				res.Outcome, res.WakeAt, res.WaitSignal = Parked, v.wakeAt, v.waitSignal
			case abort:
				res.Outcome, res.Abort = Aborted, v.err
			case *NondeterminismError:
				res.Outcome, res.Err = Failed, v.Error()
			default:
				res.Outcome, res.Err = Failed, fmt.Sprintf("workflow panicked: %v", p)
			}
		}
	}()
	out, err := fn(c, input)
	if err != nil {
		return Result{Outcome: Failed, Err: err.Error()}
	}
	b, merr := json.Marshal(out)
	if merr != nil {
		return Result{Outcome: Failed, Err: merr.Error()}
	}
	return Result{Outcome: Completed, Value: b}
}

// IsStepError reports whether err is a recorded step failure.
func IsStepError(err error) bool {
	var se *StepError
	return errors.As(err, &se)
}
