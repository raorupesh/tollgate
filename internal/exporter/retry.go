package exporter

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/raorupesh/tollgate/internal/config"
)

// ExportError classifies a failed export per the OTLP specification.
type ExportError struct {
	// Retryable is true for transient failures (HTTP 429/502/503/504,
	// network errors, gRPC UNAVAILABLE etc.).
	Retryable bool
	// RetryAfter is the server-requested delay (Retry-After header or
	// gRPC RetryInfo), zero if none was given.
	RetryAfter time.Duration
	// Reason is a short, bounded label for metrics.
	Reason string
	Err    error
}

func (e *ExportError) Error() string {
	return fmt.Sprintf("export failed (%s, retryable=%t): %v", e.Reason, e.Retryable, e.Err)
}

func (e *ExportError) Unwrap() error { return e.Err }

func permanent(reason string, err error) error {
	return &ExportError{Retryable: false, Reason: reason, Err: err}
}

func retryable(reason string, after time.Duration, err error) error {
	return &ExportError{Retryable: true, RetryAfter: after, Reason: reason, Err: err}
}

// classify returns (retryable, retryAfter, reason) for any error.
func classify(err error) (bool, time.Duration, string) {
	var ee *ExportError
	if errors.As(err, &ee) {
		return ee.Retryable, ee.RetryAfter, ee.Reason
	}
	return true, 0, "unknown"
}

// maxServerRetryAfter caps a server-provided delay so a hostile or buggy
// backend cannot park a worker indefinitely.
const maxServerRetryAfter = 5 * time.Minute

// backoff computes exponential backoff intervals with +/- jitter.
type backoff struct {
	cfg     config.RetryConfig
	attempt int
	rnd     func() float64
}

func newBackoff(cfg config.RetryConfig) *backoff {
	return &backoff{cfg: cfg, rnd: rand.Float64}
}

// next returns the wait before the next attempt. A server-provided delay
// takes precedence over the computed interval.
func (b *backoff) next(serverDelay time.Duration) time.Duration {
	if serverDelay > 0 {
		b.attempt++
		return min(serverDelay, maxServerRetryAfter)
	}
	base := float64(b.cfg.InitialInterval) * math.Pow(b.cfg.Multiplier, float64(b.attempt))
	b.attempt++
	if base > float64(b.cfg.MaxInterval) {
		base = float64(b.cfg.MaxInterval)
	}
	j := 0.0
	if b.cfg.Jitter != nil {
		j = *b.cfg.Jitter
	}
	d := base * (1 - j + 2*j*b.rnd())
	if d < 0 {
		d = 0
	}
	return time.Duration(d)
}
