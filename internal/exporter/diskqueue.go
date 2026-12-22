package exporter

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
)

// ErrDiskQueueFull is returned when a batch would exceed MaxBytes.
var ErrDiskQueueFull = errors.New("disk queue is full")

var segmentName = regexp.MustCompile(`^[0-9]{20}\.pb$`)

// DiskQueue is a FIFO of encoded export requests, one file per batch.
//
// Durability: each batch is written to a temp file, fsynced, then renamed
// into place, so a crash leaves either the whole batch or nothing (stray
// *.tmp files are removed on open). Files are created 0600 inside a 0700
// directory because they contain (already redacted) trace data.
//
// Delivery is at-least-once: a batch is deleted only after the backend
// accepted it, so a crash between send and delete can duplicate it.
type DiskQueue struct {
	dir      string
	maxBytes int64

	mu    sync.Mutex
	files []segment // oldest first
	bytes int64
	seq   uint64
}

type segment struct {
	name string
	size int64
}

// OpenDiskQueue opens (creating if needed) a queue in dir and resumes any
// batches left by a previous run.
func OpenDiskQueue(dir string, maxBytes int64) (*DiskQueue, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("disk queue: create %s: %w", dir, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("disk queue: read %s: %w", dir, err)
	}
	q := &DiskQueue{dir: dir, maxBytes: maxBytes}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() {
			continue
		}
		if filepath.Ext(name) == ".tmp" {
			_ = os.Remove(filepath.Join(dir, name)) // torn write from a crash
			continue
		}
		if !segmentName.MatchString(name) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		seq, _ := strconv.ParseUint(name[:20], 10, 64)
		q.seq = max(q.seq, seq)
		q.files = append(q.files, segment{name: name, size: info.Size()})
		q.bytes += info.Size()
	}
	slices.SortFunc(q.files, func(a, b segment) int {
		if a.name < b.name {
			return -1
		}
		if a.name > b.name {
			return 1
		}
		return 0
	})
	return q, nil
}

// Put appends one encoded batch.
func (q *DiskQueue) Put(data []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.bytes+int64(len(data)) > q.maxBytes {
		return ErrDiskQueueFull
	}
	q.seq++
	name := fmt.Sprintf("%020d.pb", q.seq)
	tmp, err := os.CreateTemp(q.dir, "batch-*.tmp")
	if err != nil {
		return fmt.Errorf("disk queue: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmpName) }
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("disk queue: write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("disk queue: sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("disk queue: close: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(q.dir, name)); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("disk queue: rename: %w", err)
	}
	q.files = append(q.files, segment{name: name, size: int64(len(data))})
	q.bytes += int64(len(data))
	return nil
}

// Peek returns the oldest batch without removing it.
func (q *DiskQueue) Peek() (name string, data []byte, ok bool, err error) {
	q.mu.Lock()
	if len(q.files) == 0 {
		q.mu.Unlock()
		return "", nil, false, nil
	}
	seg := q.files[0]
	q.mu.Unlock()
	data, err = os.ReadFile(filepath.Join(q.dir, seg.name))
	if err != nil {
		return seg.name, nil, true, fmt.Errorf("disk queue: read %s: %w", seg.name, err)
	}
	return seg.name, data, true, nil
}

// Remove deletes a batch returned by Peek.
func (q *DiskQueue) Remove(name string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, s := range q.files {
		if s.name == name {
			q.files = slices.Delete(q.files, i, i+1)
			q.bytes -= s.size
			if err := os.Remove(filepath.Join(q.dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("disk queue: remove %s: %w", name, err)
			}
			return nil
		}
	}
	return nil
}

// Len returns the number of stored batches.
func (q *DiskQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.files)
}

// Bytes returns the stored size.
func (q *DiskQueue) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}
