package server

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Codewithonyx/agentlog/internal/wal"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }
func newClock() *clock               { return &clock{t: time.UnixMilli(1_000_000)} }
func open(t *testing.T, path string, c *clock) *Server {
	t.Helper()
	s, err := Open(Config{LogPath: path, Sync: wal.SyncAlways, Lease: time.Second, Now: c.now})
	if err != nil {
		t.Fatal(err)
	}
	// Close before the temp dir is removed: Windows cannot delete an open file.
	t.Cleanup(func() { s.Close() })
	return s
}

func step(seq int, name string) Event {
	return Event{Seq: seq, Type: "step", Name: name, Result: json.RawMessage(`"ok"`)}
}

// A worker whose lease expired and was taken over must not be able to write:
// its epoch is stale. This is what stops a "zombie" worker from corrupting history.
func TestStaleWorkerIsFenced(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("worker-a")
	if _, err := s.AppendEvent("r1", a.Epoch, step(0, "one"), 0); err != nil {
		t.Fatal(err)
	}
	c.add(2 * time.Second) // worker-a stalls past its lease
	b, _ := s.Claim("worker-b")
	if b == nil || b.Epoch != a.Epoch+1 || len(b.History) != 1 {
		t.Fatalf("worker-b should take over with the history so far, got %+v", b)
	}
	if _, err := s.AppendEvent("r1", a.Epoch, step(1, "two"), 0); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale worker wrote anyway: err=%v", err)
	}
	if _, err := s.AppendEvent("r1", b.Epoch, step(1, "two"), 0); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseBlocksSecondClaim(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	s.Claim("a")
	if got, _ := s.Claim("b"); got != nil {
		t.Fatal("run claimed twice while the lease is live")
	}
	c.add(500 * time.Millisecond)
	s.Heartbeat("r1", 1)
	c.add(800 * time.Millisecond) // past the original lease, within the renewed one
	if got, _ := s.Claim("b"); got != nil {
		t.Fatal("heartbeat did not extend the lease")
	}
}

func TestEventsMustBeInOrder(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("a")
	if _, err := s.AppendEvent("r1", a.Epoch, step(1, "skip"), 0); !errors.Is(err, ErrSeq) {
		t.Fatalf("gap accepted: %v", err)
	}
	s.AppendEvent("r1", a.Epoch, step(0, "one"), 0)
	if _, err := s.AppendEvent("r1", a.Epoch, step(0, "again"), 0); !errors.Is(err, ErrSeq) {
		t.Fatalf("duplicate seq accepted: %v", err)
	}
}

// Kill the server (close without any shutdown work) and reopen: everything that
// was acknowledged must be there, including leases and parked state.
func TestRestartRebuildsState(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "log")
	s := open(t, path, c)
	s.Create("r1", "wf", json.RawMessage(`{"x":1}`))
	s.Create("r2", "wf", nil)
	a, _ := s.Claim("a")
	s.AppendEvent(a.RunID, a.Epoch, step(0, "one"), 0)
	s.Park(a.RunID, a.Epoch, 0, "approve")
	s.Signal("r2", "early", json.RawMessage(`1`))
	before := s.Stats()
	before.Syncs, before.Records = 0, 0 // properties of this process, not of the state
	s.Close()

	s2 := open(t, path, c)
	after := s2.Stats()
	after.Syncs, after.Records = 0, 0
	if after != before {
		t.Fatalf("state changed across restart:\nbefore %+v\nafter  %+v", before, after)
	}
	if v, _ := s2.Get(a.RunID); v.Events != 1 || v.Epoch != a.Epoch {
		t.Fatalf("history or epoch lost: %+v", v)
	}
}

func TestSignalWakesParkedRun(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("a")
	if _, ok, _ := s.ConsumeSignal("r1", a.Epoch, 0, "approve"); ok {
		t.Fatal("consumed a signal that never arrived")
	}
	s.Park("r1", a.Epoch, 0, "approve")
	if got, _ := s.Claim("b"); got != nil {
		t.Fatal("parked run claimed before its signal")
	}
	s.Signal("r1", "approve", json.RawMessage(`"yes"`))
	b, _ := s.Claim("b")
	if b == nil {
		t.Fatal("signal did not wake the run")
	}
	ev, ok, err := s.ConsumeSignal("r1", b.Epoch, 0, "approve")
	if err != nil || !ok || string(ev.Payload) != `"yes"` {
		t.Fatalf("consume failed: %v %v %s", err, ok, ev.Payload)
	}
}

func TestTimerFireTimeIsSetByServer(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("a")
	ev, err := s.AppendEvent("r1", a.Epoch, Event{Seq: 0, Type: "timer", Name: "wait", FireAt: 1}, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if ev.FireAt != c.now().UnixMilli()+5000 {
		t.Fatalf("fire time %d not set from server clock", ev.FireAt)
	}
	s.Park("r1", a.Epoch, ev.FireAt, "")
	c.add(4 * time.Second)
	if got, _ := s.Claim("b"); got != nil {
		t.Fatal("woke before the timer")
	}
	c.add(2 * time.Second)
	if got, _ := s.Claim("b"); got == nil {
		t.Fatal("did not wake after the timer")
	}
}

// Heartbeats are written to the log but never wait for an fsync of their own.
func TestHeartbeatsDoNotWaitForSync(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("a")
	before := s.Stats().Syncs
	for i := 0; i < 100; i++ {
		c.add(100 * time.Millisecond)
		if err := s.Heartbeat(a.RunID, a.Epoch); err != nil {
			t.Fatal(err)
		}
	}
	if after := s.Stats().Syncs; after != before {
		t.Fatalf("100 heartbeats caused %d fsyncs", after-before)
	}
	if got, _ := s.Claim("b"); got != nil {
		t.Fatal("heartbeats did not extend the lease")
	}
}

// A heartbeat that reached disk keeps its lease across a restart, and a lease
// that has run out is released even if the server keeps restarting.
func TestLeasesSurviveRestart(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "log")
	s := open(t, path, c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("a")
	c.add(800 * time.Millisecond) // the test lease is 1 s
	s.Heartbeat(a.RunID, a.Epoch) // lease now runs to +1.8 s
	s.Create("r2", "wf", nil)     // a durable write that also carries the heartbeat to disk
	s.Close()

	c.add(700 * time.Millisecond) // +1.5 s: past the claim's lease, inside the heartbeat's
	s2 := open(t, path, c)
	if got, _ := s2.Claim("b"); got != nil && got.RunID == "r1" {
		t.Fatal("restart lost the heartbeat: live worker's run taken over")
	}
	s2.Close()

	c.add(1000 * time.Millisecond) // +2.5 s: the worker has gone quiet
	s3 := open(t, path, c)
	got, _ := s3.Claim("b")
	for got != nil && got.RunID != "r1" {
		got, _ = s3.Claim("b")
	}
	if got == nil || got.Epoch != a.Epoch+1 {
		t.Fatal("expired lease was not released after restart")
	}
}

// Regression (found by the slow-disk chaos test): a run parks for a signal, the
// signal arrives, a worker claims the run and consumes it, then dies before its
// next park. The run must be claimable again once the lease runs out; it used
// to wait forever for the signal it had already consumed.
func TestRunIsReclaimableAfterConsumingItsSignal(t *testing.T) {
	c := newClock()
	s := open(t, filepath.Join(t.TempDir(), "log"), c)
	s.Create("r1", "wf", nil)
	a, _ := s.Claim("a")
	if err := s.Park(a.RunID, a.Epoch, 0, "approve"); err != nil {
		t.Fatal(err)
	}
	s.Signal("r1", "approve", json.RawMessage(`"ok"`))
	b, _ := s.Claim("b")
	if b == nil {
		t.Fatal("signalled run not claimable")
	}
	if _, ok, err := s.ConsumeSignal(b.RunID, b.Epoch, 0, "approve"); !ok || err != nil {
		t.Fatalf("consume: ok=%v err=%v", ok, err)
	}
	// worker b dies here, before parking again
	c.add(2 * time.Second)
	got, _ := s.Claim("c")
	if got == nil || got.RunID != "r1" {
		t.Fatal("run stuck waiting for a signal it already consumed")
	}
}
