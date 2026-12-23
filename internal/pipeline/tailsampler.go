package pipeline

import (
	"container/list"
	"context"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// Sink receives spans that the sampler decided to keep.
type Sink func(ctx context.Context, s []spans.Span) error

// Decision reasons (also the "reason" metric label values).
const (
	ReasonError         = "error"
	ReasonLatency       = "latency"
	ReasonDebug         = "debug"
	ReasonFloor         = "floor"
	ReasonProbabilistic = "probabilistic"
	ReasonNone          = "none"
)

// TailSampler buffers spans per trace for DecisionWait, then keeps or drops
// the whole trace. Policies, in order:
//
//  1. any span has status ERROR                     → keep ("error")
//  2. root span slower than the service's rolling pN → keep ("latency")
//  3. any span carries a configured debug attribute  → keep ("debug")
//  4. deterministic trace-ID hash below probability  → keep ("probabilistic")
//  5. Causeway floor policy needs the trace           → keep ("floor")
//
// Memory is hard-capped by MaxSpans and MaxTraces: when exceeded, the
// oldest trace is decided early with whatever spans it has. Decisions are
// cached so late spans follow their trace's decision.
type TailSampler struct {
	mu        sync.Mutex
	cfg       config.SamplingConfig
	traces    map[spans.TraceID]*traceEntry
	order     *list.List // front = oldest first-seen
	spanCount int
	cache     *decisionCache
	latency   *latencyTracker
	floor     *floorPolicy
	rnd       *rand.Rand
	// reconfigured wakes Run after Update so a new tick_interval applies
	// immediately rather than after one tick at the old interval.
	reconfigured chan struct{}

	sink    Sink
	metrics *telemetry.Metrics
	now     func() time.Time
}

type traceEntry struct {
	id    spans.TraceID
	first time.Time
	spans []spans.Span
	elem  *list.Element
}

// NewTailSampler creates a sampler that forwards kept spans to sink.
func NewTailSampler(cfg config.SamplingConfig, sink Sink, m *telemetry.Metrics) *TailSampler {
	return &TailSampler{
		cfg:     cfg,
		traces:  map[spans.TraceID]*traceEntry{},
		order:   list.New(),
		cache:   newDecisionCache(cfg.DecisionCacheSize, cfg.DecisionCacheTTL),
		latency: newLatencyTracker(cfg.Latency),
		floor:   newFloorPolicy(cfg.Floor),
		rnd:     rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())), //nolint:gosec // sampling, not security
		sink:    sink,
		metrics: m,
		now:     time.Now,

		reconfigured: make(chan struct{}, 1),
	}
}

// Update applies a new sampling config (hot reload).
func (s *TailSampler) Update(cfg config.SamplingConfig) {
	s.mu.Lock()
	s.cfg = cfg
	s.cache.resize(cfg.DecisionCacheSize, cfg.DecisionCacheTTL)
	s.latency.update(cfg.Latency)
	s.floor.update(cfg.Floor)
	s.mu.Unlock()
	select {
	case s.reconfigured <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// tickInterval returns the configured tick interval (1s if unset).
func (s *TailSampler) tickInterval() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cfg.TickInterval <= 0 {
		return time.Second
	}
	return s.cfg.TickInterval
}

// Add buffers spans. Spans of already-decided traces, and spans of traces
// decided early because of the memory cap, are forwarded immediately.
func (s *TailSampler) Add(ctx context.Context, in []spans.Span) error {
	s.mu.Lock()
	if !s.cfg.Enabled {
		s.mu.Unlock()
		s.metrics.SamplerSpans.WithLabelValues("keep").Add(float64(len(in)))
		return s.sink(ctx, in)
	}
	now := s.now()
	var out []spans.Span
	lateKeep, lateDrop := 0, 0
	for _, sp := range in {
		id := sp.TraceID()
		if keep, ok := s.cache.get(id, now); ok {
			if keep {
				out = append(out, sp)
				lateKeep++
			} else {
				lateDrop++
			}
			continue
		}
		e, ok := s.traces[id]
		if !ok {
			e = &traceEntry{id: id, first: now}
			e.elem = s.order.PushBack(e)
			s.traces[id] = e
		}
		e.spans = append(e.spans, sp)
		s.spanCount++
	}
	for (s.spanCount > s.cfg.MaxSpans || len(s.traces) > s.cfg.MaxTraces) && s.order.Len() > 0 {
		s.metrics.SamplerEvictions.Inc()
		out = append(out, s.decide(s.order.Front().Value.(*traceEntry), now)...)
	}
	s.updateGauges()
	s.mu.Unlock()

	if lateKeep > 0 {
		s.metrics.SamplerLateSpans.WithLabelValues("keep").Add(float64(lateKeep))
		s.metrics.SamplerSpans.WithLabelValues("keep").Add(float64(lateKeep))
	}
	if lateDrop > 0 {
		s.metrics.SamplerLateSpans.WithLabelValues("drop").Add(float64(lateDrop))
		s.metrics.SamplerSpans.WithLabelValues("drop").Add(float64(lateDrop))
	}
	if len(out) == 0 {
		return nil
	}
	return s.sink(ctx, out)
}

// Run decides due traces every TickInterval until stop is closed. Kept
// spans are sent to the sink with ctx. A hot-reloaded TickInterval takes
// effect immediately.
func (s *TailSampler) Run(ctx context.Context, stop <-chan struct{}) {
	interval := s.tickInterval()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-s.reconfigured:
			if d := s.tickInterval(); d != interval {
				interval = d
				t.Reset(d)
			}
		case <-t.C:
			if out := s.Tick(); len(out) > 0 {
				_ = s.sink(ctx, out) // sink errors are counted downstream
			}
		}
	}
}

// Tick decides every trace whose decision wait has elapsed and returns the
// kept spans.
func (s *TailSampler) Tick() []spans.Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var out []spans.Span
	for el := s.order.Front(); el != nil; el = s.order.Front() {
		e := el.Value.(*traceEntry)
		if now.Sub(e.first) < s.cfg.DecisionWait {
			break // order is by first-seen, so the rest are newer
		}
		out = append(out, s.decide(e, now)...)
	}
	s.updateGauges()
	return out
}

// Flush decides every buffered trace now (used at shutdown) and forwards
// kept spans to the sink.
func (s *TailSampler) Flush(ctx context.Context) error {
	s.mu.Lock()
	now := s.now()
	var out []spans.Span
	for el := s.order.Front(); el != nil; el = s.order.Front() {
		out = append(out, s.decide(el.Value.(*traceEntry), now)...)
	}
	s.updateGauges()
	s.mu.Unlock()
	if len(out) == 0 {
		return nil
	}
	return s.sink(ctx, out)
}

// Buffered returns (traces, spans) currently held.
func (s *TailSampler) Buffered() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.traces), s.spanCount
}

// decide removes e, records the decision and returns its spans if kept.
// Caller holds s.mu.
func (s *TailSampler) decide(e *traceEntry, now time.Time) []spans.Span {
	s.order.Remove(e.elem)
	delete(s.traces, e.id)
	s.spanCount -= len(e.spans)

	reason := s.evaluate(e, now)
	keep := reason != ReasonNone
	s.cache.put(e.id, keep, now)

	decision := "drop"
	if keep {
		decision = "keep"
	}
	s.metrics.SamplerTraces.WithLabelValues(decision, reason).Inc()
	s.metrics.SamplerSpans.WithLabelValues(decision).Add(float64(len(e.spans)))
	if reason == ReasonFloor {
		s.metrics.FloorKeptTraces.Inc()
	}
	if !keep {
		return nil
	}
	return e.spans
}

func (s *TailSampler) evaluate(e *traceEntry, now time.Time) string {
	cfg := &s.cfg
	root, isRoot := findRoot(e.spans)
	service := spans.UnknownService
	if root.Resource != nil {
		service = root.Resource.Service
	}
	dur := spanDuration(root.Span)

	reason := ReasonNone
	if cfg.KeepErrors && hasError(e.spans) {
		reason = ReasonError
	}
	if cfg.Latency.Enabled && root.Span != nil {
		slow := cfg.Latency.Threshold > 0 && dur > cfg.Latency.Threshold
		if isRoot {
			if thr, ok := s.latency.threshold(service); ok && dur > thr {
				slow = true
			}
			s.latency.observe(service, dur)
		}
		if slow && reason == ReasonNone {
			reason = ReasonLatency
		}
	}
	if reason == ReasonNone && len(cfg.DebugAttributes) > 0 && hasDebugAttr(e.spans, cfg.DebugAttributes) {
		reason = ReasonDebug
	}
	if reason == ReasonNone {
		p := cfg.Probability
		if sp, ok := cfg.ServiceProbability[service]; ok {
			p = sp
		}
		if KeepByProbability(e.id, p) {
			reason = ReasonProbabilistic
		}
	}
	if cfg.Floor.Enabled {
		if s.floor.consider(e.spans, reason != ReasonNone, now, s.rnd.Float64) && reason == ReasonNone {
			reason = ReasonFloor
		}
	}
	return reason
}

func (s *TailSampler) updateGauges() {
	s.metrics.SamplerBuffered.Set(float64(s.spanCount))
	s.metrics.SamplerTraceCount.Set(float64(len(s.traces)))
}

// KeepByProbability makes a deterministic decision from the trace ID, so
// that every gateway replica (and every late span) agrees on the outcome.
// The ID is mixed with SplitMix64 because not all SDKs generate fully
// random trace IDs.
func KeepByProbability(id spans.TraceID, p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	h := binary.BigEndian.Uint64(id[:8]) ^ binary.BigEndian.Uint64(id[8:])
	h = splitmix64(h)
	return h < uint64(math.Ldexp(p, 64))
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// findRoot returns the span without a parent, or the longest span if the
// root has not arrived (isRoot=false).
func findRoot(ss []spans.Span) (spans.Span, bool) {
	var longest spans.Span
	var longestDur time.Duration = -1
	for _, s := range ss {
		if len(s.Span.GetParentSpanId()) == 0 {
			return s, true
		}
		if d := spanDuration(s.Span); d > longestDur {
			longest, longestDur = s, d
		}
	}
	return longest, false
}

func spanDuration(s *tracepb.Span) time.Duration {
	start, end := s.GetStartTimeUnixNano(), s.GetEndTimeUnixNano()
	if end <= start {
		return 0
	}
	d := end - start
	if d > math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(d)
}

func hasError(ss []spans.Span) bool {
	for _, s := range ss {
		if s.Span.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
			return true
		}
	}
	return false
}

func hasDebugAttr(ss []spans.Span, rules []config.DebugRule) bool {
	for _, s := range ss {
		if matchAttrs(s.Span.GetAttributes(), rules) {
			return true
		}
		if s.Resource != nil && matchAttrs(s.Resource.Proto.GetAttributes(), rules) {
			return true
		}
	}
	return false
}

func matchAttrs(kvs []*commonpb.KeyValue, rules []config.DebugRule) bool {
	for _, kv := range kvs {
		for _, r := range rules {
			if kv.GetKey() == r.Key && (r.Value == "" || anyToString(kv.GetValue()) == r.Value) {
				return true
			}
		}
	}
	return false
}

func anyToString(v *commonpb.AnyValue) string {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(x.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(x.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(x.DoubleValue, 'g', -1, 64)
	}
	return ""
}
