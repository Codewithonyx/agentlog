// Package probe measures the facts about a disk that the log's design rests on:
// how long a small write and an fsync take, and whether a write to a file has
// to wait while an fsync of the same file is in progress.
//
// The last question decided the group-commit design. On the author's Windows
// laptop, letting every request write to the file and only sharing the fsync
// batched just 1.4 records per fsync; this probe shows why on any machine.
package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type Report struct {
	Path                  string  `json:"path"`
	WriteP50Ms            float64 `json:"write_p50_ms"`
	WriteP99Ms            float64 `json:"write_p99_ms"`
	FsyncP50Ms            float64 `json:"fsync_p50_ms"`
	FsyncP99Ms            float64 `json:"fsync_p99_ms"`
	WriteDuringFsyncP50Ms float64 `json:"write_during_fsync_p50_ms"`
	FsyncInProbeP50Ms     float64 `json:"fsync_in_probe_p50_ms"`
	// WritesWaitForFsync: a write started during an fsync took at least a
	// third of the fsync's time, so it waited for it.
	WritesWaitForFsync bool   `json:"writes_wait_for_fsync"`
	Verdict            string `json:"verdict"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func pct(ds []time.Duration, p float64) float64 {
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return ms(s[int(p*float64(len(s)-1))])
}

func Run(dir string) (Report, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Report{}, err
	}
	path := filepath.Join(dir, "probe.dat")
	os.Remove(path)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return Report{}, err
	}
	defer func() { f.Close(); os.Remove(path) }()
	rep := Report{Path: path}
	small := make([]byte, 100)
	big := make([]byte, 64<<10)

	// 1. Small writes with no fsync.
	var w []time.Duration
	for i := 0; i < 300; i++ {
		t := time.Now()
		if _, err := f.Write(small); err != nil {
			return rep, err
		}
		w = append(w, time.Since(t))
	}
	rep.WriteP50Ms, rep.WriteP99Ms = pct(w, 0.5), pct(w, 0.99)

	// 2. A small write followed by an fsync, the log's normal pattern.
	var s []time.Duration
	for i := 0; i < 100; i++ {
		f.Write(small)
		t := time.Now()
		if err := f.Sync(); err != nil {
			return rep, err
		}
		s = append(s, time.Since(t))
	}
	rep.FsyncP50Ms, rep.FsyncP99Ms = pct(s, 0.5), pct(s, 0.99)

	// 3. Start an fsync with some dirty data, then write while it runs.
	var during, syncs []time.Duration
	for i := 0; i < 40; i++ {
		f.Write(big)
		started := make(chan struct{})
		done := make(chan time.Duration)
		go func() {
			close(started)
			t := time.Now()
			f.Sync()
			done <- time.Since(t)
		}()
		<-started
		time.Sleep(300 * time.Microsecond) // let the fsync get going
		t := time.Now()
		f.Write(small)
		during = append(during, time.Since(t))
		syncs = append(syncs, <-done)
	}
	rep.WriteDuringFsyncP50Ms, rep.FsyncInProbeP50Ms = pct(during, 0.5), pct(syncs, 0.5)

	switch {
	case rep.FsyncInProbeP50Ms < 1:
		rep.Verdict = "fsync is under 1 ms here, too fast to tell whether writes wait for it"
	case rep.WriteDuringFsyncP50Ms >= rep.FsyncInProbeP50Ms/3:
		rep.WritesWaitForFsync = true
		rep.Verdict = fmt.Sprintf("writes WAIT for an fsync in progress (%.1f ms vs %.2f ms normally): only one writer should touch the file",
			rep.WriteDuringFsyncP50Ms, rep.WriteP50Ms)
	default:
		rep.Verdict = fmt.Sprintf("writes do not wait for an fsync in progress (%.2f ms during, fsync %.1f ms)",
			rep.WriteDuringFsyncP50Ms, rep.FsyncInProbeP50Ms)
	}
	return rep, nil
}
