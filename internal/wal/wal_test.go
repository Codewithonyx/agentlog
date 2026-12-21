package wal

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func writeRecords(t *testing.T, path string, n int) [][]byte {
	t.Helper()
	l, _, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	var want [][]byte
	for i := 0; i < n; i++ {
		p := []byte(fmt.Sprintf(`{"record":%d,"pad":"%s"}`, i, bytes.Repeat([]byte("x"), i%7)))
		if err := l.Append(p); err != nil {
			t.Fatal(err)
		}
		want = append(want, p)
	}
	l.Close()
	return want
}

func TestReopenReturnsEveryRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	want := writeRecords(t, path, 50)
	l, got, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("record %d differs", i)
		}
	}
}

// A crash can stop a write after any byte. Cutting the file at EVERY possible
// length must always recover exactly the records that were completely written,
// and the log must accept new appends afterwards.
func TestTornWriteAtEveryByte(t *testing.T) {
	dir := t.TempDir()
	full := filepath.Join(dir, "full")
	want := writeRecords(t, full, 6)
	data, err := os.ReadFile(full)
	if err != nil {
		t.Fatal(err)
	}
	// byte offset where each record ends
	var ends []int
	off := 0
	for _, r := range want {
		off += headerSize + len(r)
		ends = append(ends, off)
	}
	for cut := 0; cut <= len(data); cut++ {
		path := filepath.Join(dir, fmt.Sprintf("cut%d", cut))
		if err := os.WriteFile(path, data[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		l, got, err := Open(path, SyncAlways)
		if err != nil {
			t.Fatal(err)
		}
		complete := 0
		for _, e := range ends {
			if e <= cut {
				complete++
			}
		}
		if len(got) != complete {
			t.Fatalf("cut at %d: recovered %d records, want %d", cut, len(got), complete)
		}
		if err := l.Append([]byte("after-crash")); err != nil {
			t.Fatal(err)
		}
		l.Close()
		l2, again, err := Open(path, SyncAlways)
		if err != nil {
			t.Fatal(err)
		}
		l2.Close() // Windows cannot delete a file that is still open
		if len(again) != complete+1 || string(again[complete]) != "after-crash" {
			t.Fatalf("cut at %d: append after recovery not readable", cut)
		}
	}
}

// A flipped bit inside a record must be detected by the checksum; the log keeps
// the records before it and drops it and everything after.
func TestCorruptRecordIsCutOff(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	want := writeRecords(t, path, 5)
	data, _ := os.ReadFile(path)
	pos := 0
	for i := 0; i < 2; i++ {
		pos += headerSize + len(want[i])
	}
	data[pos+headerSize+3] ^= 0x40 // inside record 2's payload
	os.WriteFile(path, data, 0o644)
	l, got, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if len(got) != 2 {
		t.Fatalf("got %d records, want 2", len(got))
	}
}

// Group commit: 64 writers appending at once must all get their records back
// after reopen, and should need far fewer fsyncs than records.
func TestConcurrentAppendsShareSyncs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	l, _, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	const writers, each = 64, 20
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if err := l.Append([]byte(fmt.Sprintf("w%d-%d", w, i))); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	syncs := l.Syncs()
	l.Close()
	if syncs >= writers*each {
		t.Fatalf("%d fsyncs for %d records: no batching", syncs, writers*each)
	}
	l2, got, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if len(got) != writers*each {
		t.Fatalf("got %d records back, want %d", len(got), writers*each)
	}
	t.Logf("%d records, %d fsyncs (%.1f records per fsync)", writers*each, syncs, float64(writers*each)/float64(syncs))
}

// A record is not reported durable until an fsync that started after it was
// written has finished.
func TestWaitDurableCoversOnlyWrittenBytes(t *testing.T) {
	l, _, err := Open(filepath.Join(t.TempDir(), "log"), SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	end1, _ := l.Write([]byte("a"))
	if err := l.WaitDurable(end1); err != nil {
		t.Fatal(err)
	}
	end2, _ := l.Write([]byte("b"))
	before := l.Syncs()
	if err := l.WaitDurable(end1); err != nil || l.Syncs() != before {
		t.Fatal("already-durable offset triggered another fsync")
	}
	if err := l.WaitDurable(end2); err != nil || l.Syncs() != before+1 {
		t.Fatal("new record was not synced")
	}
}

// Write must never wait for the disk. On Windows a file write blocks while a
// flush of the same file runs; if Write touched the file, callers would queue
// behind every fsync and group commit would stop batching.
func TestWriteDoesNotWaitForAFlushInProgress(t *testing.T) {
	l, _, err := Open(filepath.Join(t.TempDir(), "log"), SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SyncDelay = 300 * time.Millisecond // a very slow disk
	end, _ := l.Write([]byte("a"))
	done := make(chan error)
	go func() { done <- l.WaitDurable(end) }()
	time.Sleep(30 * time.Millisecond) // the flush is now in progress
	start := time.Now()
	end2, _ := l.Write([]byte("b"))
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("Write waited %v for a flush in progress", d)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := l.WaitDurable(end2); err != nil {
		t.Fatal(err)
	}
	if l.Syncs() != 2 {
		t.Fatalf("got %d fsyncs, want 2", l.Syncs())
	}
}
