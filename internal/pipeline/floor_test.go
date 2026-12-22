package pipeline

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/testutil"
)

// simulate sends one single-span SERVER trace per `every` for `minutes`
// minutes through a sampler with p=0 and the floor enabled, and returns the
// kept span start times bucketed per minute.
func simulateFloor(t *testing.T, every time.Duration, minutes int, minPerMinute int) map[int64][]float64 {
	t.Helper()
	cfg := testSamplingConfig()
	cfg.DecisionWait = time.Second
	cfg.Floor = config.FloorPolicy{Enabled: true, MinSpansPerMinute: minPerMinute, SpanKinds: []string{"SERVER", "CONSUMER"}, MaxServices: 100}
	s, col, clk := newTestSampler(cfg)
	s.rnd = rand.New(rand.NewPCG(1, 2))
	start := clk.t
	end := start.Add(time.Duration(minutes) * time.Minute)
	n := uint64(0)
	for now := start; now.Before(end); now = now.Add(every) {
		clk.t = now
		add(t, s, testutil.Resource("checkout", testutil.Span(testutil.TraceID(n), 0, "GET", testutil.WithTiming(now, time.Millisecond))))
		_ = col.sink(context.Background(), s.Tick())
		n++
	}
	clk.advance(time.Hour)
	_ = col.sink(context.Background(), s.Tick())

	perMinute := map[int64][]float64{}
	for _, sp := range col.spans {
		ts := time.Unix(0, int64(sp.Span.StartTimeUnixNano))
		m := ts.Unix() / 60
		perMinute[m] = append(perMinute[m], float64(ts.Sub(time.Unix(m*60, 0)))/float64(time.Minute))
	}
	return perMinute
}

func TestFloorGuaranteesMinimumPerMinute(t *testing.T) {
	for _, every := range []time.Duration{100 * time.Millisecond, time.Second, 5 * time.Second} {
		got := simulateFloor(t, every, 10, 5)
		if len(got) != 10 {
			t.Fatalf("every=%v: kept spans in %d minutes, want 10", every, len(got))
		}
		for m, kept := range got {
			if len(kept) < 5 {
				t.Errorf("every=%v minute %d: kept %d spans, want >= 5", every, m, len(kept))
			}
			// Bounded overshoot: the floor must not turn into "keep a lot".
			if len(kept) > 12 && every < 5*time.Second {
				t.Errorf("every=%v minute %d: kept %d spans, floor overshoots", every, m, len(kept))
			}
		}
	}
}

func TestFloorSpreadsAcrossTheMinute(t *testing.T) {
	got := simulateFloor(t, 100*time.Millisecond, 20, 5)
	early, total := 0, 0
	for _, positions := range got {
		for _, p := range positions {
			total++
			if p < 0.2 {
				early++
			}
		}
	}
	// "First N spans of the minute" would put ~100% in the first 20%.
	if frac := float64(early) / float64(total); frac > 0.5 {
		t.Errorf("%.0f%% of floor-kept spans fall in the first 12s of the minute; expected a spread", frac*100)
	}
}

func TestFloorKeepsAllWhenTrafficBelowFloor(t *testing.T) {
	got := simulateFloor(t, 20*time.Second, 5, 5) // 3 spans per minute
	for m, kept := range got {
		if len(kept) != 3 {
			t.Errorf("minute %d: kept %d of 3 spans", m, len(kept))
		}
	}
}

func TestFloorIgnoresNonCandidateKinds(t *testing.T) {
	f := newFloorPolicy(config.FloorPolicy{Enabled: true, MinSpansPerMinute: 5, SpanKinds: []string{"SERVER"}, MaxServices: 10})
	res := &spans.Resource{Service: "svc"}
	sp := spans.Span{Resource: res, Span: testutil.Span(testutil.TraceID(1), 0, "c", testutil.WithKind(tracepb.Span_SPAN_KIND_CLIENT))}
	if f.consider([]spans.Span{sp}, false, time.Now(), rand.Float64) {
		t.Fatal("CLIENT spans are not floor candidates")
	}
}

func TestFloorBucketCap(t *testing.T) {
	f := newFloorPolicy(config.FloorPolicy{Enabled: true, MinSpansPerMinute: 5, SpanKinds: []string{"SERVER"}, MaxServices: 3})
	now := time.Now()
	for i := range 100 {
		res := &spans.Resource{Service: string(rune('a'+i%26)) + string(rune('A'+i/26))}
		f.consider([]spans.Span{{Resource: res, Span: testutil.Span(testutil.TraceID(uint64(i)), 0, "x")}}, false, now, rand.Float64)
	}
	if len(f.buckets) > 3*(floorLateMinutes+1) {
		t.Fatalf("bucket table grew to %d entries", len(f.buckets))
	}
}
