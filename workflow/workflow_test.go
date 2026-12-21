package workflow_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Codewithonyx/agentlog/internal/server"
	"github.com/Codewithonyx/agentlog/internal/wal"
	"github.com/Codewithonyx/agentlog/workflow"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func newServer(t *testing.T) (*server.Server, *clock) {
	c := &clock{t: time.UnixMilli(5_000_000)}
	s, err := server.Open(server.Config{LogPath: filepath.Join(t.TempDir(), "log"), Sync: wal.SyncNone, Lease: time.Second, Now: c.now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, c
}

// run claims the run and executes fn once, like one worker would.
func run(t *testing.T, s *server.Server, fn workflow.Func, opts workflow.Options) workflow.Result {
	t.Helper()
	cl, err := s.Claim("test-worker")
	if err != nil || cl == nil {
		t.Fatalf("claim: %v %v", cl, err)
	}
	res := workflow.Execute(fn, workflow.NewContext(cl.RunID, cl.Epoch, cl.History, cl.Now, s, opts), cl.Input)
	switch res.Outcome {
	case workflow.Completed:
		s.Complete(cl.RunID, cl.Epoch, res.Value, "")
	case workflow.Parked:
		s.Park(cl.RunID, cl.Epoch, res.WakeAt, res.WaitSignal)
	}
	return res
}

// effects is a receiving service that deduplicates on the idempotency key.
type effects struct {
	mu       sync.Mutex
	calls    int
	received map[string]int
}

func (e *effects) send(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if e.received == nil {
		e.received = map[string]int{}
	}
	e.received[key]++
}

func TestReplayDoesNotReExecuteRecordedSteps(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	executions := 0
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		a, _ := workflow.Step(c, "a", func(workflow.Activity) (int, error) { executions++; return 1, nil })
		b, _ := workflow.Step(c, "b", func(workflow.Activity) (int, error) { executions++; return 2, nil })
		workflow.Sleep(c, "pause", time.Second) // parks the first time
		return a + b, nil
	}
	if res := run(t, s, fn, workflow.Options{}); res.Outcome != workflow.Parked {
		t.Fatalf("expected park, got %+v", res)
	}
	clk.add(time.Second)
	res := run(t, s, fn, workflow.Options{})
	if res.Outcome != workflow.Completed || string(res.Value) != "3" {
		t.Fatalf("expected 3, got %+v %s", res, res.Value)
	}
	if executions != 2 {
		t.Fatalf("steps executed %d times in total, want 2 (replay must not re-run them)", executions)
	}
}

func TestCrashAfterStepRanBeforeRecorded(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	svc := &effects{}
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		_, err := workflow.Step(c, "send-email", func(a workflow.Activity) (string, error) {
			svc.send(a.Key)
			return "sent", nil
		})
		return "done", err
	}
	// First worker: the step runs, then the "process dies" before recording.
	crash := workflow.Options{BeforeRecord: func() { panic("simulated crash") }}
	if res := run(t, s, fn, crash); res.Outcome != workflow.Failed {
		t.Fatalf("expected the simulated crash, got %+v", res)
	}
	clk.add(2 * time.Second) // the dead worker's lease runs out
	// Second worker replays: the step was never recorded, so it runs again.
	if res := run(t, s, fn, workflow.Options{}); res.Outcome != workflow.Completed {
		t.Fatalf("expected completion, got %+v", res)
	}
	if svc.calls != 2 {
		t.Fatalf("step code should have run twice, ran %d", svc.calls)
	}
	if len(svc.received) != 1 {
		t.Fatalf("both executions must carry the same key; receiver saw %d keys", len(svc.received))
	}
}

func TestWithoutKeysTheEffectDuplicates(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	svc := &effects{}
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		_, err := workflow.Step(c, "send-email", func(a workflow.Activity) (string, error) { svc.send(a.Key); return "sent", nil })
		return nil, err
	}
	run(t, s, fn, workflow.Options{DisableIdempotencyKeys: true, BeforeRecord: func() { panic("crash") }})
	clk.add(2 * time.Second)
	run(t, s, fn, workflow.Options{DisableIdempotencyKeys: true})
	if len(svc.received) != 2 {
		t.Fatalf("ablation: expected 2 distinct keys (a duplicate email), got %d", len(svc.received))
	}
}

func TestSleepParksAndResumes(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	executions := 0
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		v, _ := workflow.Step(c, "before", func(workflow.Activity) (int, error) { executions++; return 41, nil })
		workflow.Sleep(c, "nap", 3*time.Second)
		return v + 1, nil
	}
	if res := run(t, s, fn, workflow.Options{}); res.Outcome != workflow.Parked {
		t.Fatalf("expected park, got %+v", res)
	}
	if cl, _ := s.Claim("early"); cl != nil {
		t.Fatal("claimed before the timer fired")
	}
	clk.add(3 * time.Second)
	res := run(t, s, fn, workflow.Options{})
	if res.Outcome != workflow.Completed || string(res.Value) != "42" {
		t.Fatalf("expected 42, got %+v %s", res, res.Value)
	}
	if executions != 1 {
		t.Fatalf("the step before the sleep ran %d times, want 1", executions)
	}
	if res.Replayed != 2 {
		t.Fatalf("expected 2 replayed primitives, got %d", res.Replayed)
	}
}

func TestWaitSignal(t *testing.T) {
	s, _ := newServer(t)
	s.Create("r1", "wf", nil)
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		var who string
		json.Unmarshal(workflow.WaitSignal(c, "approve"), &who)
		return "approved by " + who, nil
	}
	if res := run(t, s, fn, workflow.Options{}); res.Outcome != workflow.Parked || res.WaitSignal != "approve" {
		t.Fatalf("expected to wait for the signal, got %+v", res)
	}
	s.Signal("r1", "approve", json.RawMessage(`"deneb"`))
	res := run(t, s, fn, workflow.Options{})
	if string(res.Value) != `"approved by deneb"` {
		t.Fatalf("got %s", res.Value)
	}
}

func TestChangedCodeIsDetected(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	v1 := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		workflow.Step(c, "charge-card", func(workflow.Activity) (int, error) { return 1, nil })
		workflow.Sleep(c, "wait", time.Second)
		return nil, nil
	}
	v2 := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		workflow.Step(c, "send-receipt", func(workflow.Activity) (int, error) { return 1, nil })
		return nil, nil
	}
	run(t, s, v1, workflow.Options{})
	clk.add(2 * time.Second)
	res := run(t, s, v2, workflow.Options{})
	if res.Outcome != workflow.Failed {
		t.Fatalf("a different step at a recorded position must fail the run, got %+v", res)
	}
}

func TestFailedStepIsRecordedAndReplayed(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	attempts := 0
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		_, err := workflow.Step(c, "flaky", func(workflow.Activity) (int, error) {
			attempts++
			return 0, errors.New("upstream down")
		}, workflow.StepOptions{MaxAttempts: 3})
		workflow.Sleep(c, "then-wait", time.Second)
		if workflow.IsStepError(err) {
			return "handled: " + err.Error(), nil
		}
		return "no error?", nil
	}
	run(t, s, fn, workflow.Options{})
	clk.add(2 * time.Second)
	res := run(t, s, fn, workflow.Options{})
	if attempts != 3 {
		t.Fatalf("expected 3 attempts on the first run and none on replay, got %d", attempts)
	}
	if string(res.Value) != `"handled: upstream down"` {
		t.Fatalf("got %s", res.Value)
	}
}

// The first execution and every replay must see identical values, even where
// JSON changes Go types (an int inside map[string]any comes back as float64).
func TestFirstRunAndReplaySeeTheSameValue(t *testing.T) {
	s, clk := newServer(t)
	s.Create("r1", "wf", nil)
	var seen []string
	fn := func(c *workflow.Context, _ json.RawMessage) (any, error) {
		m, _ := workflow.Step(c, "m", func(workflow.Activity) (map[string]any, error) {
			return map[string]any{"n": 7}, nil
		})
		seen = append(seen, typeName(m["n"]))
		workflow.Sleep(c, "wait", time.Second)
		return nil, nil
	}
	run(t, s, fn, workflow.Options{})
	clk.add(2 * time.Second)
	run(t, s, fn, workflow.Options{})
	if len(seen) != 2 || seen[0] != seen[1] {
		t.Fatalf("first run and replay saw different types: %v", seen)
	}
}

func typeName(v any) string {
	switch v.(type) {
	case float64:
		return "float64"
	case int:
		return "int"
	}
	return "other"
}

// NoHistory is the baseline for the crash-cost study: nothing is recorded, so a
// rerun executes every step again, with the same keys unless keys are off too.
func TestNoHistoryReExecutesEverything(t *testing.T) {
	for _, keysOff := range []bool{false, true} {
		var keys []string
		wf := func(c *workflow.Context, _ json.RawMessage) (any, error) {
			for i := 0; i < 3; i++ {
				workflow.Step(c, fmt.Sprintf("s%d", i), func(a workflow.Activity) (int, error) {
					keys = append(keys, a.Key)
					return i, nil
				})
			}
			return "done", nil
		}
		opts := workflow.Options{NoHistory: true, DisableIdempotencyKeys: keysOff}
		recorded := []server.Event{{Seq: 0, Type: "step", Name: "s0", Result: json.RawMessage("0")}}
		for attempt := 0; attempt < 2; attempt++ {
			c := workflow.NewContext("r1", 1, recorded, 0, nil, opts) // a nil backend proves nothing is recorded
			if res := workflow.Execute(wf, c, nil); res.Outcome != workflow.Completed {
				t.Fatalf("outcome %v: %v", res.Outcome, res.Err)
			}
		}
		if len(keys) != 6 {
			t.Fatalf("keysOff=%v: %d executions, want 6 (every step, both attempts)", keysOff, len(keys))
		}
		same := keys[0] == keys[3]
		if same == keysOff {
			t.Fatalf("keysOff=%v: first-step keys across attempts equal=%v", keysOff, same)
		}
	}
}
