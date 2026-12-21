// Package wal is an append-only, crash-safe log file.
//
// Each record on disk is:
//
//	[length uint32][crc32c uint32][payload]
//
// Little-endian, CRC over the payload only. A crash in the middle of a write
// leaves a torn last record: on Open, the log is read front to back and cut
// at the first record whose length runs past the end of the file or whose
// checksum does not match. Everything before that point was fully written.
//
// Writing is split in two. Write only appends the encoded records to an
// in-memory buffer and returns their end offset. WaitDurable(end) makes them
// safe: one caller at a time becomes the flusher, takes EVERYTHING buffered so
// far, writes it to the file in one call, then (in SyncAlways mode) fsyncs.
// Callers that arrive while a flush is running queue behind it, and the next
// flush covers all of them. That is group commit.
//
// The file is touched only by the flusher, never by Write. An earlier version
// let every caller write to the file directly and only shared the fsync; on
// Windows a write blocks while a flush of the same file is running, so callers
// piled up behind each flush one at a time and batching collapsed to ~1.4
// records per fsync.
//
// Durability depends on SyncMode:
//   - SyncAlways: once WaitDurable returns, the records survive a power cut.
//   - SyncNone: once WaitDurable returns, the records are in the OS page
//     cache. They survive a process crash but not a power cut.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type SyncMode int

const (
	SyncAlways SyncMode = iota
	SyncNone
)

func ParseSyncMode(s string) (SyncMode, error) {
	switch s {
	case "always", "":
		return SyncAlways, nil
	case "none":
		return SyncNone, nil
	}
	return 0, fmt.Errorf("unknown sync mode %q (want always or none)", s)
}

const headerSize = 8

// maxRecord guards against reading a garbage length as a huge allocation.
const maxRecord = 64 << 20

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type Log struct {
	mu      sync.Mutex // guards pending, end, recs
	pending []byte     // encoded records not yet handed to the OS
	end     int64      // logical end of the log, including pending bytes
	recs    int64      // records written by this process

	flushMu sync.Mutex // one flusher at a time; guards f and everything below
	f       *os.File
	mode    SyncMode
	flushed int64        // bytes handed to the OS
	synced  int64        // bytes on stable storage
	syncs   atomic.Int64 // fsyncs issued (to measure batching); read without waiting for a flush
	err     error        // sticky: after a failed write or fsync nothing is trusted

	// SyncDelay is added before every fsync to model a slower disk, so results
	// from a slow machine can be reproduced on a fast one. Zero in production.
	SyncDelay time.Duration
}

// Open opens (or creates) the log at path and returns every intact record.
// A torn or corrupt tail is truncated away, so the file is clean for appends.
func Open(path string, mode SyncMode) (*Log, [][]byte, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, err
	}
	records, good, err := readAll(f)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if info.Size() != good {
		// Torn tail from a crash mid-write: drop it.
		if err := f.Truncate(good); err != nil {
			f.Close()
			return nil, nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, nil, err
		}
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, nil, err
	}
	return &Log{f: f, mode: mode, end: good, flushed: good, synced: good}, records, nil
}

// readAll returns the intact records and the byte offset where they end.
func readAll(f *os.File) ([][]byte, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, 0, err
	}
	var records [][]byte
	var off int64
	for {
		rest := data[off:]
		if len(rest) < headerSize {
			return records, off, nil
		}
		n := binary.LittleEndian.Uint32(rest[0:4])
		sum := binary.LittleEndian.Uint32(rest[4:8])
		if n > maxRecord || int64(len(rest)-headerSize) < int64(n) {
			return records, off, nil // torn: length runs past the end
		}
		payload := rest[headerSize : headerSize+int(n)]
		if crc32.Checksum(payload, castagnoli) != sum {
			return records, off, nil // torn or corrupt
		}
		records = append(records, append([]byte(nil), payload...))
		off += int64(headerSize) + int64(n)
	}
}

// Append writes the records and waits until they are durable.
func (l *Log) Append(payloads ...[]byte) error {
	end, err := l.Write(payloads...)
	if err != nil {
		return err
	}
	return l.WaitDurable(end)
}

// Write adds the records to the in-memory buffer and returns the offset just
// past them. Nothing reaches the file yet: pass the offset to WaitDurable
// before telling anyone the records are safe. Write never blocks on the disk.
func (l *Log) Write(payloads ...[]byte) (int64, error) {
	var buf []byte
	for _, p := range payloads {
		if len(p) > maxRecord {
			return 0, errors.New("wal: record too large")
		}
		var h [headerSize]byte
		binary.LittleEndian.PutUint32(h[0:4], uint32(len(p)))
		binary.LittleEndian.PutUint32(h[4:8], crc32.Checksum(p, castagnoli))
		buf = append(buf, h[:]...)
		buf = append(buf, p...)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = append(l.pending, buf...)
	l.end += int64(len(buf))
	l.recs += int64(len(payloads))
	return l.end, nil
}

// WaitDurable returns once every byte before end is durable (see SyncMode).
// If another flush already covered end, it returns without touching the disk.
func (l *Log) WaitDurable(end int64) error {
	l.flushMu.Lock()
	defer l.flushMu.Unlock()
	return l.flushLocked(end)
}

// flushLocked writes out the whole buffer and, in SyncAlways mode, fsyncs.
// Caller holds flushMu.
func (l *Log) flushLocked(end int64) error {
	if l.err != nil {
		return l.err
	}
	done := l.synced
	if l.mode != SyncAlways {
		done = l.flushed
	}
	if done >= end {
		return nil // an earlier flush already covered these bytes
	}
	l.mu.Lock()
	buf := l.pending
	l.pending = nil
	l.mu.Unlock()
	if len(buf) > 0 {
		if _, err := l.f.Write(buf); err != nil {
			l.err = fmt.Errorf("wal: write failed, log can no longer be trusted: %w", err)
			return l.err
		}
		l.flushed += int64(len(buf))
	}
	if l.mode != SyncAlways {
		return nil
	}
	if l.SyncDelay > 0 {
		time.Sleep(l.SyncDelay)
	}
	// If an fsync fails the error sticks: the kernel may have dropped the
	// dirty pages, so a later fsync that succeeds would not prove the data is
	// on disk (the PostgreSQL "fsyncgate" lesson).
	if err := l.f.Sync(); err != nil {
		l.err = fmt.Errorf("wal: fsync failed, log can no longer be trusted: %w", err)
		return l.err
	}
	l.synced = l.flushed
	l.syncs.Add(1)
	return nil
}

// Records reports how many records this process has written.
func (l *Log) Records() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.recs
}

// Syncs reports how many fsyncs the log has issued. It never waits for a
// flush in progress, so monitoring cannot stall behind a slow disk.
func (l *Log) Syncs() int64 { return l.syncs.Load() }

// Size is the logical end of the log, including records still buffered.
func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.end
}

// Close writes out anything buffered (without an fsync) and closes the file.
func (l *Log) Close() error {
	l.flushMu.Lock()
	defer l.flushMu.Unlock()
	if l.err == nil {
		l.mu.Lock()
		buf := l.pending
		l.pending = nil
		l.mu.Unlock()
		if len(buf) > 0 {
			l.f.Write(buf)
		}
	}
	return l.f.Close()
}
