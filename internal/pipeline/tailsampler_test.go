package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
	"github.com/raorupesh/tollgate/internal/testutil"
)

type collector struct {
	mu    sync.Mutex
	spans []spans.Span
}

func (c *collector) sink(_ context.Context, s []spans.Span) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spans = append(c.spans, s...)
	return nil
}

func (c *collector) traces() map[spans.TraceID]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[spans.TraceID]int{}
	for _, s := range c.spans {
		out[s.TraceID()]++
	}
	return out
}

type fakeClock struct{ t time.Time }

func (f *fakeClock) now() time.Time          { return f.t }
func (f *fakeClock) advance(d time.Duration) { f.t = f.t.Add(d) }

func testSamplingConfig() config.SamplingConfig {
	c := config.Default().Sampling
	c.Floor.Enabled = false
	c.Latency.Enabled = false
	c.Probability = 0
	c.Shards = 1 // exact-cap tests assume one buffer; sharding has its own tests
	return c
}

func newTestSampler(cfg config.SamplingConfig) (*TailSampler, *collector, *fakeClock) {
	col := &collector{}
	s := NewTailSampler(cfg, col.sink, telemetry.NewMetrics())
	clk := &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	s.now = clk.now
	return s, col, clk
}

func add(t *testing.T, s *TailSampler, rss ...*tracepb.ResourceSpans) {
	t.Helper()
	if err := s.Add(context.Background(), spans.Flatten(rss)); err != nil {
		t.Fatal(err)
	}
}

func tid(n uint64) spans.TraceID {
	var id spans.TraceID
	copy(id[:], testutil.TraceID(n))
	return id
}

// The core guarantee: every error trace is kept at every sampling rate.
func TestErrorTracesAlwaysKept(t *testing.T) {
	for _, p := range []float64{0, 0.001, 0.01, 0.1, 0.5, 1} {
		cfg := testSamplingConfig()
		cfg.Probability = p
		s, col, clk := newTestSampler(cfg)
		const n = 2000
		for i := range uint64(n) {
			id := testutil.TraceID(i)
			opts := []testutil.SpanOpt{testutil.WithParent(testutil.SpanID(0))}
			if i%10 == 0 { // the error is on a child span, not the root
				opts = append(opts, testutil.WithError())
			}
			add(t, s, testutil.Resource("svc",
				testutil.Span(id, 0, "root"),
				testutil.Span(id, 1, "child", opts...)))
		}
		clk.advance(cfg.DecisionWait)
		_ = col.sink(context.Background(), s.Tick())
		kept := col.traces()
		for i := uint64(0); i < n; i += 10 {
			if kept[tid(i)] != 2 {
				t.Fatalf("p=%v: error trace %d not fully kept (%d spans)", p, i, kept[tid(i)])
			}
		}
		if p == 0 && len(kept) != n/10 {
			t.Errorf("p=0: kept %d traces, want only the %d error traces", len(kept), n/10)
		}
	}
}

func TestProbabilisticRateAndDeterminism(t *testing.T) {
	const n = 20000
	for _, p := range []float64{0.01, 0.1, 0.5} {
		kept := 0
		for i := range uint64(n) {
			first := KeepByProbability(tid(i), p)
			if first {
				kept++
			}
			// Determinism: a second replica (fresh call) must agree.
			if again := KeepByProbability(tid(i), p); again != first {
				t.Fatal("decision must be deterministic")
			}
		}
		got := float64(kept) / n
		if got < p*0.8 || got > p*1.2 {
			t.Errorf("p=%v: kept fraction %.4f outside ±20%%", p, got)
		}
	}
	if KeepByProbability(tid(1), 0) || !KeepByProbability(tid(1), 1) {
		t.Error("p=0 must drop and p=1 must keep")
	}
}

func TestServiceProbabilityOverride(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.ServiceProbability = map[string]float64{"vip": 1}
	s, col, clk := newTestSampler(cfg)
	add(t, s, testutil.Resource("vip", testutil.Span(testutil.TraceID(1), 0, "root")))
	add(t, s, testutil.Resource("other", testutil.Span(testutil.TraceID(2), 0, "root")))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	if k := col.traces(); k[tid(1)] != 1 || k[tid(2)] != 0 {
		t.Fatalf("override not applied: %v", k)
	}
}

func TestLatencyPolicyKeepsSlowTraces(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.Latency = config.LatencyPolicy{Enabled: true, Percentile: 0.99, WindowSize: 200, MinSamples: 100, MaxServices: 10}
	s, col, clk := newTestSampler(cfg)
	start := clk.t
	// Warm up with 150 fast traces (10ms).
	for i := range uint64(150) {
		add(t, s, testutil.Resource("api", testutil.Span(testutil.TraceID(i), 0, "root", testutil.WithTiming(start, 10*time.Millisecond))))
	}
	clk.advance(cfg.DecisionWait)
	s.Tick()
	slow, fast := uint64(1000), uint64(1001)
	add(t, s, testutil.Resource("api", testutil.Span(testutil.TraceID(slow), 0, "root", testutil.WithTiming(start, 2*time.Second))))
	add(t, s, testutil.Resource("api", testutil.Span(testutil.TraceID(fast), 0, "root", testutil.WithTiming(start, 10*time.Millisecond))))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	k := col.traces()
	if k[tid(slow)] != 1 {
		t.Error("slow trace should be kept by the latency policy")
	}
	if k[tid(fast)] != 0 {
		t.Error("fast trace should be dropped at p=0")
	}
}

func TestLatencyAbsoluteThreshold(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.Latency = config.LatencyPolicy{Enabled: true, Percentile: 0.99, WindowSize: 100, MinSamples: 100, MaxServices: 10, Threshold: time.Second}
	s, col, clk := newTestSampler(cfg)
	add(t, s, testutil.Resource("api", testutil.Span(testutil.TraceID(1), 0, "root", testutil.WithTiming(clk.t, 3*time.Second))))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	if col.traces()[tid(1)] != 1 {
		t.Error("trace above absolute threshold should be kept even before min_samples")
	}
}

func TestDebugAttributeKeepsTrace(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.DebugAttributes = []config.DebugRule{{Key: "tollgate.debug", Value: "true"}}
	s, col, clk := newTestSampler(cfg)
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(1), 0, "root",
		testutil.WithAttrs(testutil.Str("tollgate.debug", "true")))))
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(2), 0, "root",
		testutil.WithAttrs(testutil.Str("tollgate.debug", "false")))))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	if k := col.traces(); k[tid(1)] != 1 || k[tid(2)] != 0 {
		t.Fatalf("debug policy: %v", k)
	}
}

func TestDecisionWaitAndLateSpans(t *testing.T) {
	cfg := testSamplingConfig()
	s, col, clk := newTestSampler(cfg)
	id := testutil.TraceID(1)
	add(t, s, testutil.Resource("svc", testutil.Span(id, 0, "root", testutil.WithError())))
	clk.advance(cfg.DecisionWait - time.Millisecond)
	if out := s.Tick(); len(out) != 0 {
		t.Fatal("decided before the decision wait elapsed")
	}
	clk.advance(time.Millisecond)
	_ = col.sink(context.Background(), s.Tick())
	// A late child arrives after the decision: it must follow "keep".
	add(t, s, testutil.Resource("svc", testutil.Span(id, 1, "late", testutil.WithParent(testutil.SpanID(0)))))
	if col.traces()[tid(1)] != 2 {
		t.Fatal("late span of a kept trace should be forwarded immediately")
	}
	// A late span of a dropped trace must be dropped.
	drop := testutil.TraceID(2)
	add(t, s, testutil.Resource("svc", testutil.Span(drop, 0, "root")))
	clk.advance(cfg.DecisionWait)
	s.Tick()
	add(t, s, testutil.Resource("svc", testutil.Span(drop, 1, "late")))
	if tr, _ := s.Buffered(); tr != 0 || col.traces()[tid(2)] != 0 {
		t.Fatal("late span of a dropped trace should be dropped, not buffered")
	}
}

func TestMemoryCapEvictsOldest(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.MaxTraces = 10
	cfg.MaxSpans = 25
	s, col, _ := newTestSampler(cfg)
	for i := range uint64(100) {
		opts := []testutil.SpanOpt{}
		if i < 50 {
			opts = append(opts, testutil.WithError())
		}
		add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(i), 0, "a", opts...), testutil.Span(testutil.TraceID(i), 1, "b")))
		traces, spanCount := s.Buffered()
		if traces > cfg.MaxTraces || spanCount > cfg.MaxSpans {
			t.Fatalf("cap exceeded: %d traces, %d spans", traces, spanCount)
		}
	}
	// Evicted error traces are still kept (decided early, not dropped).
	k := col.traces()
	for i := range uint64(50) {
		if k[tid(i)] != 2 {
			t.Fatalf("evicted error trace %d was not kept", i)
		}
	}
}

func TestTraceThatNeverEnds(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.MaxSpans = 100
	s, col, clk := newTestSampler(cfg)
	id := testutil.TraceID(42)
	for i := range uint64(10_000) {
		opts := []testutil.SpanOpt{testutil.WithParent(testutil.SpanID(0))}
		if i == 0 {
			opts = append(opts, testutil.WithError())
		}
		add(t, s, testutil.Resource("svc", testutil.Span(id, i+1, "work", opts...)))
		if _, n := s.Buffered(); n > cfg.MaxSpans {
			t.Fatalf("buffer grew to %d spans", n)
		}
		if i%1000 == 0 {
			clk.advance(time.Second)
			_ = col.sink(context.Background(), s.Tick())
		}
	}
	clk.advance(time.Hour)
	_ = col.sink(context.Background(), s.Tick())
	if got := col.traces()[tid(42)]; got != 10_000 {
		t.Fatalf("kept %d of 10000 spans of an error trace", got)
	}
}

func TestFlushDecidesEverything(t *testing.T) {
	cfg := testSamplingConfig()
	s, col, _ := newTestSampler(cfg)
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(1), 0, "root", testutil.WithError())))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if tr, _ := s.Buffered(); tr != 0 || col.traces()[tid(1)] != 1 {
		t.Fatal("flush should decide and forward buffered traces")
	}
}

func TestSamplingDisabledPassesThrough(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.Enabled = false
	s, col, _ := newTestSampler(cfg)
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(1), 0, "root")))
	if col.traces()[tid(1)] != 1 {
		t.Fatal("disabled sampler should forward immediately")
	}
}

func TestRunTicksAndStops(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.DecisionWait = 20 * time.Millisecond
	cfg.TickInterval = 5 * time.Millisecond
	col := &collector{}
	s := NewTailSampler(cfg, col.sink, telemetry.NewMetrics())
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { s.Run(context.Background(), stop); close(done) }()
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(1), 0, "root", testutil.WithError())))
	deadline := time.Now().Add(2 * time.Second)
	for col.traces()[tid(1)] != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	<-done
	if col.traces()[tid(1)] != 1 {
		t.Fatal("Run did not decide the trace")
	}
}

// A hot-reloaded tick_interval must apply at once, not after one more tick
// at the old interval.
func TestRunAppliesReloadedTickInterval(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.DecisionWait = time.Millisecond
	cfg.TickInterval = time.Hour // would never tick during the test
	col := &collector{}
	s := NewTailSampler(cfg, col.sink, telemetry.NewMetrics())
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { s.Run(context.Background(), stop); close(done) }()
	defer func() { close(stop); <-done }()

	cfg.TickInterval = 5 * time.Millisecond
	s.Update(cfg)
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(7), 0, "root", testutil.WithError())))
	deadline := time.Now().Add(5 * time.Second)
	for col.traces()[tid(7)] != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if col.traces()[tid(7)] != 1 {
		t.Fatal("trace not decided: the reloaded tick interval was not applied")
	}
}

func childSpan(id []byte, opts ...testutil.SpanOpt) *tracepb.Span {
	return testutil.Span(id, 1, "child", append([]testutil.SpanOpt{testutil.WithParent(testutil.SpanID(0))}, opts...)...)
}

// A late ERROR root overrides a cached "drop", and later spans of the trace
// follow the new decision.
func TestLateErrorOverridesDrop(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.MaxDecisionWait = cfg.DecisionWait // decide without waiting for the root
	m := telemetry.NewMetrics()
	col := &collector{}
	s := NewTailSampler(cfg, col.sink, m)
	clk := &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	s.now = clk.now
	id := testutil.TraceID(1)
	add(t, s, testutil.Resource("svc", childSpan(id)))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	if col.traces()[tid(1)] != 0 {
		t.Fatal("setup: the child-only trace should have been dropped")
	}
	add(t, s, testutil.Resource("svc", testutil.Span(id, 0, "root", testutil.WithError())))
	add(t, s, testutil.Resource("svc", testutil.Span(id, 2, "after", testutil.WithParent(testutil.SpanID(0)))))
	if got := col.traces()[tid(1)]; got != 2 {
		t.Fatalf("late ERROR root and the span after it should be kept, got %d spans", got)
	}
	if v := promtest.ToFloat64(m.SamplerOverrides.WithLabelValues(ReasonError)); v != 1 {
		t.Errorf("override metric = %v, want 1", v)
	}
}

func TestLateDebugKeepsWholeBatch(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.DebugAttributes = []config.DebugRule{{Key: "tollgate.debug", Value: "true"}}
	s, col, clk := newTestSampler(cfg)
	id := testutil.TraceID(42)
	add(t, s, testutil.Resource("svc", testutil.Span(id, 0, "root")))
	clk.advance(cfg.DecisionWait)
	if len(s.Tick()) != 0 {
		t.Fatal("expected the original root to be dropped")
	}
	add(t, s, testutil.Resource("svc", childSpan(id),
		testutil.Span(id, 2, "debug", testutil.WithParent(testutil.SpanID(0)),
			testutil.WithAttrs(testutil.Str("tollgate.debug", "true")))))
	if got := col.traces()[tid(42)]; got != 2 {
		t.Fatalf("late debug override kept %d of 2 spans", got)
	}
}

func TestLateSlowRootOverridesDrop(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.MaxDecisionWait = cfg.DecisionWait
	cfg.Latency.Enabled = true
	cfg.Latency.Threshold = time.Second
	s, col, clk := newTestSampler(cfg)
	id := testutil.TraceID(2)
	add(t, s, testutil.Resource("svc", childSpan(id)))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	add(t, s, testutil.Resource("svc", testutil.Span(id, 0, "root", testutil.WithTiming(clk.now().Add(-20*time.Second), 15*time.Second))))
	if col.traces()[tid(2)] != 1 {
		t.Fatal("a late 15s root (threshold 1s) should override the cached drop")
	}
	// A fast late root must not.
	fast := testutil.TraceID(3)
	add(t, s, testutil.Resource("svc", childSpan(fast)))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	add(t, s, testutil.Resource("svc", testutil.Span(fast, 0, "root", testutil.WithTiming(clk.now(), 10*time.Millisecond))))
	if col.traces()[tid(3)] != 0 {
		t.Error("a fast late root must follow the cached drop")
	}
}

func TestEvictedTraceLateErrorIsKept(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.MaxSpans = 1
	s, col, _ := newTestSampler(cfg)
	add(t, s, testutil.Resource("svc", childSpan(testutil.TraceID(4))))
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(5), 0, "other")))
	add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(4), 0, "root", testutil.WithError())))
	if col.traces()[tid(4)] == 0 {
		t.Fatal("an ERROR root arriving after an early eviction should be kept")
	}
	if _, n := s.Buffered(); n > cfg.MaxSpans {
		t.Errorf("memory cap broken: %d spans buffered", n)
	}
}

// A trace without its root waits past decision_wait (up to
// max_decision_wait), then is decided whole as soon as the root arrives.
func TestRootlessTraceWaitsForRoot(t *testing.T) {
	cfg := testSamplingConfig() // max_decision_wait 30s, decision_wait 10s
	s, col, clk := newTestSampler(cfg)
	id := testutil.TraceID(6)
	add(t, s, testutil.Resource("svc", childSpan(id)))
	clk.advance(cfg.DecisionWait)
	if out := s.Tick(); len(out) != 0 {
		t.Fatal("decided before the root arrived")
	}
	if tr, _ := s.Buffered(); tr != 1 {
		t.Fatal("rootless trace should still be buffered")
	}
	clk.advance(5 * time.Second)
	add(t, s, testutil.Resource("svc", testutil.Span(id, 0, "root", testutil.WithError())))
	if got := col.traces()[tid(6)]; got != 2 {
		t.Fatalf("whole trace (child + root) should be kept on root arrival, got %d spans", got)
	}
	if tr, _ := s.Buffered(); tr != 0 {
		t.Error("trace should no longer be buffered")
	}
}

func TestRootlessTraceDecidedAtMaxWait(t *testing.T) {
	cfg := testSamplingConfig()
	s, col, clk := newTestSampler(cfg)
	add(t, s, testutil.Resource("svc", childSpan(testutil.TraceID(7), testutil.WithError())))
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	clk.advance(cfg.MaxDecisionWait - cfg.DecisionWait - time.Millisecond)
	_ = col.sink(context.Background(), s.Tick())
	if col.traces()[tid(7)] != 0 {
		t.Fatal("decided before max_decision_wait")
	}
	clk.advance(time.Millisecond)
	_ = col.sink(context.Background(), s.Tick())
	if col.traces()[tid(7)] != 1 {
		t.Fatal("rootless error trace should be decided (kept) at max_decision_wait")
	}
}

// Waiting for roots must not break the memory caps.
func TestRootlessWaitRespectsMemoryCaps(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.MaxTraces = 10
	s, _, clk := newTestSampler(cfg)
	for i := range uint64(100) {
		add(t, s, testutil.Resource("svc", childSpan(testutil.TraceID(1000+i))))
		if i%10 == 0 {
			clk.advance(cfg.DecisionWait)
			s.Tick()
		}
		if tr, _ := s.Buffered(); tr > cfg.MaxTraces {
			t.Fatalf("%d traces buffered, cap %d", tr, cfg.MaxTraces)
		}
	}
}

func TestShardedSamplerCapsAndErrors(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.Shards = 8
	cfg.MaxSpans = 1000
	cfg.MaxTraces = 1000
	s, col, clk := newTestSampler(cfg)
	if s.Shards() != 8 {
		t.Fatalf("shards = %d", s.Shards())
	}
	const n = 5000
	for i := range uint64(n) {
		var opts []testutil.SpanOpt
		if i%10 == 0 {
			opts = append(opts, testutil.WithError())
		}
		add(t, s, testutil.Resource("svc", testutil.Span(testutil.TraceID(i), 0, "root", opts...)))
		if _, sp := s.Buffered(); sp > cfg.MaxSpans+s.Shards()-1 {
			t.Fatalf("%d spans buffered, cap %d (+%d rounding)", sp, cfg.MaxSpans, s.Shards()-1)
		}
	}
	clk.advance(cfg.DecisionWait)
	_ = col.sink(context.Background(), s.Tick())
	_ = s.Flush(context.Background())
	got := col.traces()
	for i := uint64(0); i < n; i += 10 {
		if got[tid(i)] != 1 {
			t.Fatalf("error trace %d not kept", i)
		}
	}
	if len(got) != n/10 {
		t.Errorf("kept %d traces, want exactly the %d error traces at p=0", len(got), n/10)
	}
}

func TestShardCountBounds(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.Shards = 64
	cfg.MaxTraces = 3
	if n := shardCount(cfg); n != 3 {
		t.Errorf("shards should not exceed max_traces, got %d", n)
	}
	cfg.Shards = 0
	cfg.MaxTraces, cfg.MaxSpans = 1<<20, 1<<20
	if n := shardCount(cfg); n < 1 || n > maxShards {
		t.Errorf("auto shard count out of range: %d", n)
	}
}

// Many workers adding concurrently (run under -race in CI).
func TestShardedSamplerConcurrentAdd(t *testing.T) {
	cfg := testSamplingConfig()
	cfg.Shards = 4
	col := &collector{}
	s := NewTailSampler(cfg, col.sink, telemetry.NewMetrics())
	var wg sync.WaitGroup
	for w := range uint64(8) {
		wg.Go(func() {
			for i := range uint64(500) {
				id := testutil.TraceID(w*1_000_000 + i)
				_ = s.Add(context.Background(), spans.Flatten([]*tracepb.ResourceSpans{
					testutil.Resource("svc", testutil.Span(id, 0, "root", testutil.WithError())),
				}))
			}
		})
	}
	wg.Wait()
	_ = s.Flush(context.Background())
	if got := len(col.traces()); got != 8*500 {
		t.Fatalf("kept %d error traces, want %d", got, 8*500)
	}
}
