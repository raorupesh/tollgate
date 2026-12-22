package config

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWatcherAppliesValidAndRejectsInvalid(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tollgate.yaml")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(minimal)
	h, err := HashFile(p)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var applied []float64
	var results []bool
	w := NewWatcher(p, h, 50*time.Millisecond, func(c *Config) error {
		mu.Lock()
		defer mu.Unlock()
		applied = append(applied, c.Sampling.Probability)
		return nil
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), func(ok bool) {
		mu.Lock()
		defer mu.Unlock()
		results = append(results, ok)
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	time.Sleep(100 * time.Millisecond) // let the watch register

	waitFor := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			l := len(results)
			mu.Unlock()
			if l >= n {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for reload #%d", n)
	}

	write(minimal + "sampling:\n  probability: 0.42\n")
	waitFor(1)
	write(minimal + "sampling:\n  probability: 7\n") // invalid
	waitFor(2)

	mu.Lock()
	defer mu.Unlock()
	if len(applied) != 1 || applied[0] != 0.42 {
		t.Errorf("applied = %v, want [0.42]", applied)
	}
	if !results[0] || results[1] {
		t.Errorf("results = %v, want [true false]", results)
	}
}
