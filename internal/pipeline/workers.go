package pipeline

import (
	"context"
	"log/slog"
	"sync"

	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// Workers drain the ingest queue: redact → flatten → tail sampler.
//
// Redaction runs before anything else sees the data, so PII never reaches
// the sampler buffer, the batcher, the exporters or the on-disk queue.
type Workers struct {
	queue    *Queue
	redactor *Redactor
	sampler  *TailSampler
	n        int
	metrics  *telemetry.Metrics
	logger   *slog.Logger
	wg       sync.WaitGroup
}

// NewWorkers creates n workers (n >= 1).
func NewWorkers(n int, q *Queue, r *Redactor, s *TailSampler, m *telemetry.Metrics, logger *slog.Logger) *Workers {
	if n < 1 {
		n = 1
	}
	return &Workers{queue: q, redactor: r, sampler: s, n: n, metrics: m, logger: logger}
}

// Start launches the workers. They exit when the queue is closed and
// drained; ctx bounds how long a hand-off downstream may block.
func (w *Workers) Start(ctx context.Context) {
	for range w.n {
		w.wg.Go(func() {
			for {
				req, ok := w.queue.Get()
				if !ok {
					return
				}
				w.process(ctx, req)
			}
		})
	}
}

// Wait blocks until every worker has exited.
func (w *Workers) Wait() { w.wg.Wait() }

func (w *Workers) process(ctx context.Context, req *Request) {
	defer func() {
		if r := recover(); r != nil {
			w.metrics.ProcessingErrors.Inc()
			w.logger.Error("pipeline worker recovered from panic; request dropped", "panic", r, "spans", req.SpanCount)
		}
	}()
	w.redactor.Process(req.ResourceSpans)
	s := spans.Flatten(req.ResourceSpans)
	w.metrics.ProcessedSpans.Add(float64(len(s)))
	if err := w.sampler.Add(ctx, s); err != nil {
		w.metrics.ProcessingErrors.Inc()
		w.logger.Warn("pipeline hand-off failed; spans dropped", "error", err, "spans", len(s))
	}
}
