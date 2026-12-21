// Package worker claims runs from the history server and executes them.
package worker

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Codewithonyx/agentlog/internal/client"
	"github.com/Codewithonyx/agentlog/internal/server"
	"github.com/Codewithonyx/agentlog/workflow"
)

type Worker struct {
	ID          string
	Client      *client.Client
	Registry    map[string]workflow.Func
	Concurrency int
	Poll        time.Duration
	Heartbeat   time.Duration // should be well under the server's lease
	Options     workflow.Options
	Logger      *log.Logger // nil = quiet

	Stats Stats
}

type Stats struct {
	Executions atomic.Int64 // workflow function invocations (first runs + replays)
	Completed  atomic.Int64
	Parked     atomic.Int64
	Aborted    atomic.Int64
	Replayed   atomic.Int64 // steps answered from history instead of executed
}

func (w *Worker) logf(f string, a ...any) {
	if w.Logger != nil {
		w.Logger.Printf("[%s] "+f, append([]any{w.ID}, a...)...)
	}
}

// Run polls for work until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	n := max(w.Concurrency, 1)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				claim, err := w.Client.Claim(w.ID)
				if err != nil || claim == nil {
					sleep(ctx, w.Poll)
					continue
				}
				w.process(claim)
			}
		}()
	}
	wg.Wait()
}

func (w *Worker) process(cl *server.ClaimResult) {
	fn, ok := w.Registry[cl.Workflow]
	if !ok {
		w.Client.Complete(cl.RunID, cl.Epoch, nil, "unknown workflow "+cl.Workflow)
		return
	}
	// Keep the lease alive while the code runs. If the server says we were
	// fenced, the next record call fails too and the run is abandoned.
	stop := make(chan struct{})
	var hb sync.WaitGroup
	hb.Add(1)
	go func() {
		defer hb.Done()
		t := time.NewTicker(w.Heartbeat)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if err := w.Client.Heartbeat(cl.RunID, cl.Epoch); errors.Is(err, server.ErrFenced) {
					return
				}
			}
		}
	}()

	c := workflow.NewContext(cl.RunID, cl.Epoch, cl.History, cl.Now, w.Client, w.Options)
	res := workflow.Execute(fn, c, cl.Input)
	close(stop)
	hb.Wait()

	w.Stats.Executions.Add(1)
	w.Stats.Replayed.Add(int64(res.Replayed))
	switch res.Outcome {
	case workflow.Completed:
		if err := w.Client.Complete(cl.RunID, cl.Epoch, res.Value, ""); err == nil {
			w.Stats.Completed.Add(1)
		}
	case workflow.Failed:
		w.logf("run %s failed: %s", cl.RunID, res.Err)
		w.Client.Complete(cl.RunID, cl.Epoch, nil, res.Err)
	case workflow.Parked:
		w.Stats.Parked.Add(1)
		w.Client.Park(cl.RunID, cl.Epoch, res.WakeAt, res.WaitSignal)
	case workflow.Aborted:
		w.Stats.Aborted.Add(1)
		w.logf("run %s abandoned: %v", cl.RunID, res.Abort)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
