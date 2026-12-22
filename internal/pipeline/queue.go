// Package pipeline contains Tollgate's processing stages: the bounded ingest
// queue, rate limiting, redaction, tail sampling (with the Causeway floor
// policy) and batching.
package pipeline

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/telemetry"
)

// ErrQueueFull means the ingest queue is at capacity; callers must reject
// the request with a retryable error instead of blocking.
var ErrQueueFull = errors.New("ingest queue is full")

// ErrQueueClosed means the queue no longer accepts requests (shutdown).
var ErrQueueClosed = errors.New("ingest queue is closed")

// Request is one accepted export request travelling through the pipeline.
type Request struct {
	Tenant        string
	ResourceSpans []*tracepb.ResourceSpans
	SpanCount     int
	Received      time.Time
}

// Queue is a bounded, non-blocking-on-put FIFO between receivers and
// workers. It is bounded twice: by request count (channel capacity) and by
// total buffered spans, so memory stays bounded whatever the request sizes.
type Queue struct {
	ch       chan *Request
	maxSpans int64
	spans    atomic.Int64
	mu       sync.RWMutex // guards closed and sends against close
	closed   bool
	metrics  *telemetry.Metrics
}

// NewQueue creates a queue holding at most size requests and maxSpans spans.
func NewQueue(size, maxSpans int, m *telemetry.Metrics) *Queue {
	q := &Queue{ch: make(chan *Request, size), maxSpans: int64(maxSpans), metrics: m}
	m.QueueCapacity.Set(float64(size))
	m.QueueSpanLimit.Set(float64(maxSpans))
	return q
}

// TryPut enqueues r without blocking. It returns ErrQueueFull when either
// bound would be exceeded and ErrQueueClosed after Close.
func (q *Queue) TryPut(r *Request) error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return ErrQueueClosed
	}
	n := int64(r.SpanCount)
	if q.spans.Add(n) > q.maxSpans {
		q.spans.Add(-n)
		return ErrQueueFull
	}
	select {
	case q.ch <- r:
		q.metrics.QueueSpans.Set(float64(q.spans.Load()))
		q.metrics.QueueRequests.Set(float64(len(q.ch)))
		return nil
	default:
		q.spans.Add(-n)
		return ErrQueueFull
	}
}

// Get blocks until a request is available. ok is false once the queue is
// closed and drained.
func (q *Queue) Get() (*Request, bool) {
	r, ok := <-q.ch
	if !ok {
		return nil, false
	}
	q.spans.Add(-int64(r.SpanCount))
	q.metrics.QueueSpans.Set(float64(q.spans.Load()))
	q.metrics.QueueRequests.Set(float64(len(q.ch)))
	return r, true
}

// Close stops accepting requests. Buffered requests remain readable.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.ch)
	}
}

// Utilization returns the fuller of the two bounds as a fraction in [0, 1].
func (q *Queue) Utilization() float64 {
	byReq := float64(len(q.ch)) / float64(cap(q.ch))
	bySpan := float64(q.spans.Load()) / float64(q.maxSpans)
	if byReq > bySpan {
		return byReq
	}
	return bySpan
}

// Spans returns the number of buffered spans.
func (q *Queue) Spans() int64 { return q.spans.Load() }
