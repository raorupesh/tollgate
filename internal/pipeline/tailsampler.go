package pipeline

import (
	"container/list"
	"context"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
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

// maxShards bounds the number of sampler shards.
const maxShards = 256

// TailSampler buffers spans per trace for DecisionWait, then keeps or drops
// the whole trace. Policies, in order:
//
//  1. any span has status ERROR                     → keep ("error")
//  2. root span slower than the service's rolling pN → keep ("latency")
//  3. any span carries a configured debug attribute  → keep ("debug")
//  4. deterministic trace-ID hash below probability  → keep ("probabilistic")
//  5. Causeway floor policy needs the trace           → keep ("floor")
//
// A trace whose root span has not arrived when DecisionWait ends waits up
// to MaxDecisionWait for it. Decisions are cached so late spans follow
// their trace's decision, except that a late ERROR span, slow root or
// debug span overrides a cached "drop" (spans dropped before that are
// gone, so such a trace is partial).
//
// The sampler is split into shards by trace ID, each with its own lock,
// buffer, decision cache and share of the memory caps, so pipeline workers
// do not contend on one mutex. The latency windows and the floor policy are
// shared across shards behind policyMu. Lock order: shard.mu, then policyMu.
type TailSampler struct {
	cfg    atomic.Pointer[config.SamplingConfig]
	shards []*samplerShard

	policyMu sync.Mutex
	latency  *latencyTracker
	floor    *floorPolicy
	rnd      *rand.Rand

	spanTotal  atomic.Int64
	traceTotal atomic.Int64
	awaitRoot  atomic.Int64

	// reconfigured wakes Run after Update so a new tick_interval applies
	// immediately rather than after one tick at the old interval.
	reconfigured chan struct{}

	sink    Sink
	metrics *telemetry.Metrics
	now     func() time.Time
}

// samplerShard owns the traces whose ID hashes to it. Every field is
// guarded by mu.
type samplerShard struct {
	mu        sync.Mutex
	cfg       config.SamplingConfig // with this shard's share of the caps
	traces    map[spans.TraceID]*traceEntry
	pending   *list.List // waiting for decision_wait; front = oldest first-seen
	rootless  *list.List // past decision_wait, waiting for the root; front = oldest
	spanCount int
	cache     *decisionCache
}

type traceEntry struct {
	id       spans.TraceID
	first    time.Time
	spans    []spans.Span
	hasRoot  bool
	rootless bool // on the rootless list
	elem     *list.Element
}

// NewTailSampler creates a sampler that forwards kept spans to sink.
func NewTailSampler(cfg config.SamplingConfig, sink Sink, m *telemetry.Metrics) *TailSampler {
	s := &TailSampler{
		latency:      newLatencyTracker(cfg.Latency),
		floor:        newFloorPolicy(cfg.Floor),
		rnd:          rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())), //nolint:gosec // sampling, not security
		reconfigured: make(chan struct{}, 1),
		sink:         sink,
		metrics:      m,
		now:          time.Now,
	}
	s.cfg.Store(&cfg)
	n := shardCount(cfg)
	s.shards = make([]*samplerShard, n)
	for i := range s.shards {
		sc := shardConfig(cfg, n)
		s.shards[i] = &samplerShard{
			cfg:      sc,
			traces:   map[spans.TraceID]*traceEntry{},
			pending:  list.New(),
			rootless: list.New(),
			cache:    newDecisionCache(sc.DecisionCacheSize, sc.DecisionCacheTTL),
		}
	}
	return s
}

// shardCount resolves cfg.Shards (0 = GOMAXPROCS), never giving a shard
// less than one trace and one span of capacity.
func shardCount(cfg config.SamplingConfig) int {
	n := cfg.Shards
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	n = min(n, maxShards, max(cfg.MaxTraces, 1), max(cfg.MaxSpans, 1))
	return max(n, 1)
}

// shardConfig divides the memory caps and the decision cache across n
// shards (rounding up, so the totals are at most the configured caps plus
// n-1).
func shardConfig(cfg config.SamplingConfig, n int) config.SamplingConfig {
	div := func(v int) int { return (max(v, 1)-1)/n + 1 }
	cfg.MaxTraces = div(cfg.MaxTraces)
	cfg.MaxSpans = div(cfg.MaxSpans)
	cfg.DecisionCacheSize = div(cfg.DecisionCacheSize)
	return cfg
}

// shardFor maps a trace ID to its shard. The mix differs from
// KeepByProbability's, so shard choice and keep decisions are independent.
func (s *TailSampler) shardFor(id spans.TraceID) *samplerShard {
	if len(s.shards) == 1 {
		return s.shards[0]
	}
	h := splitmix64(binary.BigEndian.Uint64(id[8:]) ^ 0x6a09e667f3bcc909)
	return s.shards[h%uint64(len(s.shards))]
}

// Shards returns the number of shards.
func (s *TailSampler) Shards() int { return len(s.shards) }

// Update applies a new sampling config (hot reload). The shard count is
// fixed at construction; a changed sampling.shards needs a restart.
func (s *TailSampler) Update(cfg config.SamplingConfig) {
	s.cfg.Store(&cfg)
	n := len(s.shards)
	for _, sh := range s.shards {
		sc := shardConfig(cfg, n)
		sh.mu.Lock()
		sh.cfg = sc
		sh.cache.resize(sc.DecisionCacheSize, sc.DecisionCacheTTL)
		sh.mu.Unlock()
	}
	s.policyMu.Lock()
	s.latency.update(cfg.Latency)
	s.floor.update(cfg.Floor)
	s.policyMu.Unlock()
	select {
	case s.reconfigured <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// tickInterval returns the configured tick interval (1s if unset).
func (s *TailSampler) tickInterval() time.Duration {
	if d := s.cfg.Load().TickInterval; d > 0 {
		return d
	}
	return time.Second
}

// Add buffers spans. Spans of already-decided traces, and spans of traces
// decided early because of the memory cap, are forwarded immediately.
func (s *TailSampler) Add(ctx context.Context, in []spans.Span) error {
	if !s.cfg.Load().Enabled {
		s.metrics.SamplerSpans.WithLabelValues("keep").Add(float64(len(in)))
		return s.sink(ctx, in)
	}
	var out []spans.Span
	if len(s.shards) == 1 {
		out = s.shards[0].add(s, in)
	} else {
		parts := make(map[*samplerShard][]spans.Span, min(len(in), len(s.shards)))
		for _, sp := range in {
			sh := s.shardFor(sp.TraceID())
			parts[sh] = append(parts[sh], sp)
		}
		for sh, part := range parts {
			out = append(out, sh.add(s, part)...)
		}
	}
	s.updateGauges()
	if len(out) == 0 {
		return nil
	}
	return s.sink(ctx, out)
}

func (sh *samplerShard) add(s *TailSampler, in []spans.Span) []spans.Span {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	now := s.now()
	cfg := &sh.cfg

	// A late ERROR span, slow root or debug span overrides a cached
	// "drop", for every span of that trace in this call and later.
	for _, sp := range in {
		id := sp.TraceID()
		if keep, ok := sh.cache.get(id, now); ok && !keep {
			if reason := s.lateKeepReason(sp, cfg); reason != "" {
				sh.cache.put(id, true, now)
				s.metrics.SamplerOverrides.WithLabelValues(reason).Inc()
			}
		}
	}

	var out []spans.Span
	var rootArrived []*traceEntry
	lateKeep, lateDrop := 0, 0
	for _, sp := range in {
		id := sp.TraceID()
		if keep, ok := sh.cache.get(id, now); ok {
			if keep {
				out = append(out, sp)
				lateKeep++
			} else {
				lateDrop++
			}
			continue
		}
		e, ok := sh.traces[id]
		if !ok {
			e = &traceEntry{id: id, first: now}
			e.elem = sh.pending.PushBack(e)
			sh.traces[id] = e
			s.traceTotal.Add(1)
		}
		e.spans = append(e.spans, sp)
		sh.spanCount++
		s.spanTotal.Add(1)
		if len(sp.Span.GetParentSpanId()) == 0 && !e.hasRoot {
			e.hasRoot = true
			if e.rootless {
				rootArrived = append(rootArrived, e)
			}
		}
	}
	// A trace that was only waiting for its root is decided as soon as the
	// root arrives.
	for _, e := range rootArrived {
		if sh.traces[e.id] == e {
			out = append(out, sh.decide(s, e, now)...)
		}
	}
	for (sh.spanCount > cfg.MaxSpans || len(sh.traces) > cfg.MaxTraces) && len(sh.traces) > 0 {
		s.metrics.SamplerEvictions.Inc()
		out = append(out, sh.decide(s, sh.oldest(), now)...)
	}

	if lateKeep > 0 {
		s.metrics.SamplerLateSpans.WithLabelValues("keep").Add(float64(lateKeep))
		s.metrics.SamplerSpans.WithLabelValues("keep").Add(float64(lateKeep))
	}
	if lateDrop > 0 {
		s.metrics.SamplerLateSpans.WithLabelValues("drop").Add(float64(lateDrop))
		s.metrics.SamplerSpans.WithLabelValues("drop").Add(float64(lateDrop))
	}
	return out
}

// oldest returns the trace first seen earliest. Every rootless trace was
// first seen before every pending one. Caller holds sh.mu.
func (sh *samplerShard) oldest() *traceEntry {
	if el := sh.rootless.Front(); el != nil {
		return el.Value.(*traceEntry)
	}
	return sh.pending.Front().Value.(*traceEntry)
}

// lateKeepReason reports why a span arriving after its trace was dropped
// should still keep the trace, or "" if it should not. Caller holds the
// span's shard lock.
func (s *TailSampler) lateKeepReason(sp spans.Span, cfg *config.SamplingConfig) string {
	if cfg.KeepErrors && sp.Span.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
		return ReasonError
	}
	if cfg.Latency.Enabled && len(sp.Span.GetParentSpanId()) == 0 {
		d := spanDuration(sp.Span)
		if cfg.Latency.Threshold > 0 && d > cfg.Latency.Threshold {
			return ReasonLatency
		}
		service := spans.UnknownService
		if sp.Resource != nil {
			service = sp.Resource.Service
		}
		s.policyMu.Lock()
		thr, ok := s.latency.threshold(service)
		s.policyMu.Unlock()
		if ok && d > thr {
			return ReasonLatency
		}
	}
	if len(cfg.DebugAttributes) > 0 && hasDebugAttr([]spans.Span{sp}, cfg.DebugAttributes) {
		return ReasonDebug
	}
	return ""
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

// Tick decides every trace whose wait has elapsed and returns the kept
// spans.
func (s *TailSampler) Tick() []spans.Span {
	var out []spans.Span //nolint:prealloc // usually a few spans per tick; sizing for the whole buffer would waste memory every tick
	for _, sh := range s.shards {
		out = append(out, sh.tick(s)...)
	}
	s.updateGauges()
	return out
}

func (sh *samplerShard) tick(s *TailSampler) []spans.Span {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	now := s.now()
	cfg := &sh.cfg
	var out []spans.Span
	for el := sh.pending.Front(); el != nil; el = sh.pending.Front() {
		e := el.Value.(*traceEntry)
		if now.Sub(e.first) < cfg.DecisionWait {
			break // ordered by first-seen, so the rest are newer
		}
		if !e.hasRoot && cfg.MaxDecisionWait > cfg.DecisionWait {
			// Wait longer for the root: it often carries the error or
			// the latency that decides the trace.
			sh.pending.Remove(el)
			e.elem, e.rootless = sh.rootless.PushBack(e), true
			s.awaitRoot.Add(1)
			continue
		}
		out = append(out, sh.decide(s, e, now)...)
	}
	for el := sh.rootless.Front(); el != nil; el = sh.rootless.Front() {
		e := el.Value.(*traceEntry)
		if now.Sub(e.first) < cfg.MaxDecisionWait {
			break
		}
		out = append(out, sh.decide(s, e, now)...)
	}
	return out
}

// Flush decides every buffered trace now (used at shutdown) and forwards
// kept spans to the sink.
func (s *TailSampler) Flush(ctx context.Context) error {
	out := make([]spans.Span, 0, max(s.spanTotal.Load(), 0)) // capacity hint; kept spans are a subset
	for _, sh := range s.shards {
		sh.mu.Lock()
		now := s.now()
		for len(sh.traces) > 0 {
			out = append(out, sh.decide(s, sh.oldest(), now)...)
		}
		sh.mu.Unlock()
	}
	s.updateGauges()
	if len(out) == 0 {
		return nil
	}
	return s.sink(ctx, out)
}

// Buffered returns (traces, spans) currently held.
func (s *TailSampler) Buffered() (int, int) {
	traces, n := 0, 0
	for _, sh := range s.shards {
		sh.mu.Lock()
		traces += len(sh.traces)
		n += sh.spanCount
		sh.mu.Unlock()
	}
	return traces, n
}

// decide removes e, records the decision and returns its spans if kept.
// Caller holds sh.mu.
func (sh *samplerShard) decide(s *TailSampler, e *traceEntry, now time.Time) []spans.Span {
	if e.rootless {
		sh.rootless.Remove(e.elem)
		s.awaitRoot.Add(-1)
	} else {
		sh.pending.Remove(e.elem)
	}
	delete(sh.traces, e.id)
	sh.spanCount -= len(e.spans)
	s.spanTotal.Add(-int64(len(e.spans)))
	s.traceTotal.Add(-1)

	reason := s.evaluate(e, &sh.cfg, now)
	keep := reason != ReasonNone
	sh.cache.put(e.id, keep, now)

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

// evaluate applies the policies to a whole trace. Caller holds the trace's
// shard lock; the shared latency and floor state are locked here.
func (s *TailSampler) evaluate(e *traceEntry, cfg *config.SamplingConfig, now time.Time) string {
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
	debug := reason == ReasonNone && len(cfg.DebugAttributes) > 0 && hasDebugAttr(e.spans, cfg.DebugAttributes)

	s.policyMu.Lock()
	defer s.policyMu.Unlock()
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
	if reason == ReasonNone && debug {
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
	s.metrics.SamplerBuffered.Set(float64(s.spanTotal.Load()))
	s.metrics.SamplerTraceCount.Set(float64(s.traceTotal.Load()))
	s.metrics.SamplerAwaitRoot.Set(float64(s.awaitRoot.Load()))
}

// KeepByProbability makes a deterministic decision from the trace ID, so
// that every gateway replica (and every late span) agrees on the outcome
// of the probability check. The ID is mixed with SplitMix64 because not
// all SDKs generate fully random trace IDs.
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
