// Package exporter sends batches to OTLP backends with OTLP-compliant
// retry semantics and an optional on-disk queue for outages.
package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// Sender performs a single export attempt.
type Sender interface {
	Send(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) error
	Close() error
}

type item struct {
	req   *coltracepb.ExportTraceServiceRequest
	spans int
}

// Exporter owns a bounded queue of batches, a pool of workers that send
// them with retry, and (optionally) a disk queue.
//
// Without a disk queue, a backend outage makes workers retry until
// MaxElapsedTime; the queue fills, Submit blocks, and backpressure reaches
// the receivers, which answer 429 / RESOURCE_EXHAUSTED with Retry-After.
//
// With a disk queue, a failed batch is spilled to disk and, while the
// backend is marked unhealthy, new batches go straight to disk instead of
// waiting on retries. A replayer drains the disk queue in the background
// and marks the backend healthy again on the first success.
type Exporter struct {
	name    string
	cfg     config.ExporterConfig
	sender  Sender
	queue   chan item
	disk    *DiskQueue
	healthy atomic.Bool
	metrics *telemetry.Metrics
	logger  *slog.Logger

	closeMu sync.RWMutex
	closed  bool
	workers sync.WaitGroup
	replay  sync.WaitGroup
	stop    chan struct{}
}

// New builds an exporter from config.
func New(cfg config.ExporterConfig, version string, m *telemetry.Metrics, logger *slog.Logger) (*Exporter, error) {
	var (
		s   Sender
		err error
	)
	switch cfg.Type {
	case "otlphttp":
		s, err = newHTTPSender(cfg, version)
	case "otlpgrpc":
		s, err = newGRPCSender(cfg, version)
	default:
		err = fmt.Errorf("unknown exporter type %q", cfg.Type)
	}
	if err != nil {
		return nil, fmt.Errorf("exporter %s: %w", cfg.Name, err)
	}
	return NewWithSender(cfg, s, m, logger)
}

// NewWithSender builds an exporter around a custom Sender (used in tests).
func NewWithSender(cfg config.ExporterConfig, s Sender, m *telemetry.Metrics, logger *slog.Logger) (*Exporter, error) {
	e := &Exporter{
		name:    cfg.Name,
		cfg:     cfg,
		sender:  s,
		queue:   make(chan item, cfg.QueueSize),
		metrics: m,
		logger:  logger.With("exporter", cfg.Name),
		stop:    make(chan struct{}),
	}
	e.healthy.Store(true)
	m.ExporterHealthy.WithLabelValues(e.name).Set(1)
	if cfg.DiskQueue.Enabled {
		dq, err := OpenDiskQueue(cfg.DiskQueue.Dir, cfg.DiskQueue.MaxBytes)
		if err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("exporter %s: %w", cfg.Name, err)
		}
		e.disk = dq
		e.updateDiskGauges()
		if n := dq.Len(); n > 0 {
			e.logger.Info("resuming batches from disk queue", "batches", n, "bytes", dq.Bytes())
		}
	}
	return e, nil
}

// Name returns the exporter name.
func (e *Exporter) Name() string { return e.name }

// Healthy reports whether the last export attempt succeeded.
func (e *Exporter) Healthy() bool { return e.healthy.Load() }

// Start launches workers (and the replayer). ctx bounds every send and
// retry wait; cancel it to abandon in-flight work at the shutdown deadline.
func (e *Exporter) Start(ctx context.Context) {
	for range e.cfg.Workers {
		e.workers.Go(func() {
			for it := range e.queue {
				e.metrics.ExportQueueLen.WithLabelValues(e.name).Set(float64(len(e.queue)))
				e.export(ctx, it)
			}
		})
	}
	if e.disk != nil {
		e.replay.Go(func() { e.replayLoop(ctx) })
	}
}

// Submit enqueues a batch. With queue_full_policy "block" (the default) it
// waits while the queue is full, which is how backpressure reaches the
// receivers. With "drop" it skips waiting for queue space. A full queue
// triggers a synchronous disk spill if configured, otherwise a counted
// drop (reason "queue_full").
func (e *Exporter) Submit(ctx context.Context, req *coltracepb.ExportTraceServiceRequest, n int) {
	it := item{req: req, spans: n}
	e.closeMu.RLock()
	defer e.closeMu.RUnlock()
	if e.closed {
		e.fail(it, "shutdown")
		return
	}
	if e.cfg.QueueFullPolicy == "drop" {
		select {
		case e.queue <- it:
			e.metrics.ExportQueueLen.WithLabelValues(e.name).Set(float64(len(e.queue)))
		default:
			e.fail(it, "queue_full")
		}
		return
	}
	select {
	case e.queue <- it:
		e.metrics.ExportQueueLen.WithLabelValues(e.name).Set(float64(len(e.queue)))
	case <-ctx.Done():
		e.fail(it, "shutdown")
	}
}

// Shutdown stops accepting batches and waits for workers to drain the
// queue. Workers stop retrying once the ctx passed to Start is cancelled;
// unsent batches then go to the disk queue (if enabled).
func (e *Exporter) Shutdown() error {
	e.closeMu.Lock()
	if !e.closed {
		e.closed = true
		close(e.queue)
	}
	e.closeMu.Unlock()
	e.workers.Wait()
	close(e.stop)
	e.replay.Wait()
	return e.sender.Close()
}

func (e *Exporter) export(ctx context.Context, it item) {
	if e.disk != nil && !e.healthy.Load() {
		e.spill(it)
		return
	}
	retryOn := e.cfg.Retry.Enabled == nil || *e.cfg.Retry.Enabled
	b := newBackoff(e.cfg.Retry)
	start := time.Now()
	for {
		err := e.sendOnce(ctx, it.req)
		if err == nil {
			e.metrics.ExportedSpans.WithLabelValues(e.name).Add(float64(it.spans))
			return
		}
		retry, after, reason := classify(err)
		if !retry {
			e.metrics.ExportFailed.WithLabelValues(e.name, reason).Add(float64(it.spans))
			e.logger.Warn("export rejected by backend (not retryable); batch dropped", "error", err, "spans", it.spans)
			return
		}
		if ctx.Err() != nil {
			e.fail(it, "shutdown")
			return
		}
		if !retryOn {
			e.fail(it, reason)
			return
		}
		wait := b.next(after)
		if time.Since(start)+wait > e.cfg.Retry.MaxElapsedTime {
			e.logger.Warn("export retries exhausted", "error", err, "spans", it.spans, "elapsed", time.Since(start).Round(time.Millisecond))
			e.fail(it, "retry_exhausted")
			return
		}
		e.metrics.ExportRetries.WithLabelValues(e.name).Inc()
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			e.fail(it, "shutdown")
			return
		}
		if e.disk != nil && !e.healthy.Load() {
			// Another worker or the replayer saw the outage too: stop
			// holding this batch in memory and let the replayer own it.
			e.spill(it)
			return
		}
	}
}

// sendOnce performs one attempt and updates latency and health metrics.
func (e *Exporter) sendOnce(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) error {
	start := time.Now()
	err := e.sender.Send(ctx, req)
	result := "ok"
	if err != nil {
		result = "error"
	}
	e.metrics.ExportLatency.WithLabelValues(e.name, result).Observe(time.Since(start).Seconds())
	if err == nil {
		e.setHealthy(true)
	} else if retry, _, _ := classify(err); retry && ctx.Err() == nil {
		e.setHealthy(false)
	}
	return err
}

func (e *Exporter) setHealthy(h bool) {
	if e.healthy.Swap(h) != h {
		v := 0.0
		if h {
			v = 1
			e.logger.Info("backend healthy again")
		} else {
			e.logger.Warn("backend unhealthy")
		}
		e.metrics.ExporterHealthy.WithLabelValues(e.name).Set(v)
	}
}

// fail spills the batch to disk if possible, otherwise drops it.
func (e *Exporter) fail(it item, reason string) {
	if e.disk != nil {
		e.spill(it)
		return
	}
	e.metrics.ExportFailed.WithLabelValues(e.name, reason).Add(float64(it.spans))
	e.logger.Warn("batch dropped", "reason", reason, "spans", it.spans)
}

func (e *Exporter) spill(it item) {
	data, err := proto.Marshal(it.req)
	if err == nil {
		err = e.disk.Put(data)
	}
	if err != nil {
		reason := "write_error"
		if errors.Is(err, ErrDiskQueueFull) {
			reason = "full"
		}
		e.metrics.DiskQueueDropped.WithLabelValues(e.name, reason).Inc()
		e.metrics.ExportFailed.WithLabelValues(e.name, "diskqueue_"+reason).Add(float64(it.spans))
		e.logger.Warn("disk queue rejected batch; dropped", "error", err, "spans", it.spans)
		return
	}
	e.metrics.DiskQueueSpilled.WithLabelValues(e.name).Inc()
	e.updateDiskGauges()
}

func (e *Exporter) updateDiskGauges() {
	e.metrics.DiskQueueBytes.WithLabelValues(e.name).Set(float64(e.disk.Bytes()))
	e.metrics.DiskQueueFiles.WithLabelValues(e.name).Set(float64(e.disk.Len()))
}

// replayLoop drains the disk queue, backing off while the backend fails.
func (e *Exporter) replayLoop(ctx context.Context) {
	interval := e.cfg.DiskQueue.ReplayInterval
	t := time.NewTicker(interval)
	defer t.Stop()
	failures := 0
	var notBefore time.Time
	for {
		select {
		case <-e.stop:
			return
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if time.Now().Before(notBefore) {
			continue
		}
		for {
			select {
			case <-e.stop:
				return
			default:
			}
			name, data, ok, err := e.disk.Peek()
			if !ok {
				break
			}
			if err != nil {
				e.dropFromDisk(name, "read_error", err)
				continue
			}
			req := &coltracepb.ExportTraceServiceRequest{}
			if err := proto.Unmarshal(data, req); err != nil {
				e.dropFromDisk(name, "corrupt", err)
				continue
			}
			n := spans.Count(req.ResourceSpans)
			err = e.sendOnce(ctx, req)
			if err == nil {
				if rerr := e.disk.Remove(name); rerr != nil {
					e.logger.Error("disk queue remove failed", "error", rerr)
				}
				e.metrics.DiskQueueReplay.WithLabelValues(e.name).Inc()
				e.metrics.ExportedSpans.WithLabelValues(e.name).Add(float64(n))
				e.updateDiskGauges()
				failures = 0
				continue
			}
			retry, after, reason := classify(err)
			if !retry {
				e.dropFromDisk(name, reason, err)
				e.metrics.ExportFailed.WithLabelValues(e.name, reason).Add(float64(n))
				continue
			}
			failures++
			wait := min(interval*time.Duration(1<<min(failures, 5)), 30*time.Second)
			notBefore = time.Now().Add(max(wait, after))
			break
		}
	}
}

func (e *Exporter) dropFromDisk(name, reason string, err error) {
	e.logger.Warn("dropping batch from disk queue", "reason", reason, "error", err, "file", name)
	if rerr := e.disk.Remove(name); rerr != nil {
		e.logger.Error("disk queue remove failed", "error", rerr)
	}
	e.metrics.DiskQueueDropped.WithLabelValues(e.name, reason).Inc()
	e.updateDiskGauges()
}

// Fanout returns a batcher export func that submits each batch to every
// exporter, in order. The request is shared read-only between exporters.
// An exporter with queue_full_policy "block" can therefore delay the ones
// after it while its backend is down; "drop" prevents that.
func Fanout(exps []*Exporter) func(ctx context.Context, req *coltracepb.ExportTraceServiceRequest, n int) {
	return func(ctx context.Context, req *coltracepb.ExportTraceServiceRequest, n int) {
		for _, e := range exps {
			e.Submit(ctx, req, n)
		}
	}
}
