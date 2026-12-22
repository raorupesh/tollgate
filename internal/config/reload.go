package config

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
)

// ApplyFunc applies a freshly loaded, validated config. Returning an error
// marks the reload as failed; the previous config stays in effect.
type ApplyFunc func(*Config) error

// Watcher reloads the config file when it changes on disk.
//
// It watches the parent directory rather than the file: editors and
// Kubernetes ConfigMap updates replace the file via rename/symlink swap,
// which a watch on the file itself would miss. Events are debounced and the
// file content is hashed so that unrelated directory churn is ignored.
type Watcher struct {
	path     string
	debounce time.Duration
	apply    ApplyFunc
	logger   *slog.Logger
	onResult func(ok bool)
	lastHash [32]byte
}

// NewWatcher creates a watcher for path. initial is the content hash of the
// config currently in effect (see HashFile); onResult (optional) is called
// after every reload attempt.
func NewWatcher(path string, initial [32]byte, debounce time.Duration, apply ApplyFunc, logger *slog.Logger, onResult func(ok bool)) *Watcher {
	if debounce <= 0 {
		debounce = 250 * time.Millisecond
	}
	if onResult == nil {
		onResult = func(bool) {}
	}
	return &Watcher{path: path, debounce: debounce, apply: apply, logger: logger, onResult: onResult, lastHash: initial}
}

// HashFile returns the SHA-256 of the file's content.
func HashFile(path string) ([32]byte, error) {
	data, err := readLimited(path)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}

// Run blocks until ctx is cancelled.
func (w *Watcher) Run(ctx context.Context) error {
	fw, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("create file watcher: %w", err)
	}
	defer fw.Close()
	dir := filepath.Dir(w.path)
	if err := fw.Add(dir); err != nil {
		return fmt.Errorf("watch %s: %w", dir, err)
	}

	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-fw.Events:
			if !ok {
				return nil
			}
			if ev.Op == fsnotify.Chmod {
				continue
			}
			timer.Reset(w.debounce)
		case err, ok := <-fw.Errors:
			if !ok {
				return nil
			}
			w.logger.Warn("config watcher error", "error", err)
		case <-timer.C:
			w.reload()
		}
	}
}

func (w *Watcher) reload() {
	data, err := readLimited(w.path)
	if err != nil {
		w.logger.Error("config reload: read failed; keeping previous config", "error", err)
		w.onResult(false)
		return
	}
	h := sha256.Sum256(data)
	if bytes.Equal(h[:], w.lastHash[:]) {
		return
	}
	cfg, err := Parse(data)
	if err != nil {
		w.logger.Error("config reload: invalid config; keeping previous config", "error", err)
		w.lastHash = h // do not re-log the same invalid content
		w.onResult(false)
		return
	}
	if err := w.apply(cfg); err != nil {
		w.logger.Error("config reload: apply failed; keeping previous config", "error", err)
		w.lastHash = h
		w.onResult(false)
		return
	}
	w.lastHash = h
	w.logger.Info("config reloaded", "path", w.path)
	w.onResult(true)
}

func readLimited(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // operator-supplied path
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxConfigBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > MaxConfigBytes {
		return nil, fmt.Errorf("config file exceeds %d bytes", MaxConfigBytes)
	}
	return data, nil
}
