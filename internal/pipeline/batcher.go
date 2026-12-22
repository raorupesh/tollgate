package pipeline

import (
	"context"
	"sync"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// ExportFunc receives a flushed batch. It may block: blocking is how
// backpressure travels from a slow backend up to the receivers.
type ExportFunc func(ctx context.Context, req *coltracepb.ExportTraceServiceRequest, spanCount int)

// Batcher groups spans into export requests bounded by span count and
// approximate encoded size, flushing at least every MaxWait.
type Batcher struct {
	cfg     config.BatchConfig
	in      chan []spans.Span
	export  ExportFunc
	metrics *telemetry.Metrics
	closeMu sync.RWMutex
	closed  bool
	done    chan struct{}
}

// perSpanOverhead approximates the bytes a span adds beyond its own
// encoding (ScopeSpans/ResourceSpans framing). Batches are size-bounded
// approximately; backends should allow some headroom over MaxBytes.
const perSpanOverhead = 16

// NewBatcher creates a batcher. Call Run in a goroutine, then Close.
func NewBatcher(cfg config.BatchConfig, export ExportFunc, m *telemetry.Metrics) *Batcher {
	return &Batcher{cfg: cfg, in: make(chan []spans.Span, 64), export: export, metrics: m, done: make(chan struct{})}
}

// Add hands spans to the batcher, blocking while its input is full.
func (b *Batcher) Add(ctx context.Context, s []spans.Span) error {
	if len(s) == 0 {
		return nil
	}
	b.closeMu.RLock()
	defer b.closeMu.RUnlock()
	if b.closed {
		return ErrQueueClosed
	}
	select {
	case b.in <- s:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops accepting spans; Run flushes what it holds and returns.
func (b *Batcher) Close() {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.in)
	}
}

// Done is closed when Run has returned.
func (b *Batcher) Done() <-chan struct{} { return b.done }

// Run batches until Close, then flushes. ctx is passed to the export func.
func (b *Batcher) Run(ctx context.Context) {
	defer close(b.done)
	var (
		buf   []spans.Span
		bytes int
	)
	timer := time.NewTimer(b.cfg.MaxWait)
	timer.Stop()
	timerOn := false
	flush := func(trigger string) {
		if len(buf) == 0 {
			return
		}
		req := &coltracepb.ExportTraceServiceRequest{ResourceSpans: spans.Group(buf)}
		b.metrics.BatchesFlushed.WithLabelValues(trigger).Inc()
		b.metrics.BatchSpans.Observe(float64(len(buf)))
		n := len(buf)
		buf, bytes = nil, 0
		if timerOn {
			timer.Stop()
			timerOn = false
		}
		b.export(ctx, req, n)
	}
	for {
		select {
		case in, ok := <-b.in:
			if !ok {
				flush("shutdown")
				return
			}
			for _, s := range in {
				sz := 0
				if b.cfg.MaxBytes > 0 {
					sz = proto.Size(s.Span) + perSpanOverhead
					if len(buf) > 0 && bytes+sz > b.cfg.MaxBytes {
						flush("max_bytes")
					}
				}
				buf = append(buf, s)
				bytes += sz
				if len(buf) >= b.cfg.MaxSpans {
					flush("max_spans")
				}
			}
			if len(buf) > 0 && !timerOn {
				timer.Reset(b.cfg.MaxWait)
				timerOn = true
			}
		case <-timer.C:
			timerOn = false
			flush("max_wait")
		}
	}
}
