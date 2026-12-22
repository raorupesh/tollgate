package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
	"github.com/raorupesh/tollgate/internal/testutil"
)

type batchSink struct {
	mu      sync.Mutex
	batches []*coltracepb.ExportTraceServiceRequest
	counts  []int
}

func (b *batchSink) export(_ context.Context, r *coltracepb.ExportTraceServiceRequest, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.batches = append(b.batches, r)
	b.counts = append(b.counts, n)
}

func (b *batchSink) snapshot() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]int(nil), b.counts...)
}

func mkSpans(n int, svc string) []spans.Span {
	rs := testutil.Resource(svc)
	for i := range n {
		rs.ScopeSpans[0].Spans = append(rs.ScopeSpans[0].Spans, testutil.Span(testutil.TraceID(uint64(i)), uint64(i), "op"))
	}
	return spans.Flatten([]*tracepb.ResourceSpans{rs})
}

func TestBatcherMaxSpansAndShutdownFlush(t *testing.T) {
	sink := &batchSink{}
	b := NewBatcher(config.BatchConfig{MaxSpans: 10, MaxWait: time.Hour}, sink.export, telemetry.NewMetrics())
	go b.Run(context.Background())
	if err := b.Add(context.Background(), mkSpans(25, "svc")); err != nil {
		t.Fatal(err)
	}
	b.Close()
	<-b.Done()
	got := sink.snapshot()
	if len(got) != 3 || got[0] != 10 || got[1] != 10 || got[2] != 5 {
		t.Fatalf("batches = %v, want [10 10 5]", got)
	}
	if err := b.Add(context.Background(), mkSpans(1, "svc")); err == nil {
		t.Fatal("Add after Close should fail")
	}
}

func TestBatcherMaxWait(t *testing.T) {
	sink := &batchSink{}
	b := NewBatcher(config.BatchConfig{MaxSpans: 1000, MaxWait: 20 * time.Millisecond}, sink.export, telemetry.NewMetrics())
	go b.Run(context.Background())
	defer func() { b.Close(); <-b.Done() }()
	_ = b.Add(context.Background(), mkSpans(3, "svc"))
	deadline := time.Now().Add(2 * time.Second)
	for len(sink.snapshot()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := sink.snapshot(); len(got) != 1 || got[0] != 3 {
		t.Fatalf("batches = %v, want [3] after max_wait", got)
	}
}

func TestBatcherMaxBytes(t *testing.T) {
	sink := &batchSink{}
	in := mkSpans(50, "svc")
	one := proto.Size(in[0].Span) + perSpanOverhead
	b := NewBatcher(config.BatchConfig{MaxSpans: 1000, MaxBytes: one * 10, MaxWait: time.Hour}, sink.export, telemetry.NewMetrics())
	go b.Run(context.Background())
	_ = b.Add(context.Background(), in)
	b.Close()
	<-b.Done()
	total := 0
	for _, n := range sink.snapshot() {
		if n > 10 {
			t.Fatalf("batch of %d spans exceeds byte budget for 10", n)
		}
		total += n
	}
	if total != 50 {
		t.Fatalf("lost spans: %d", total)
	}
}

func TestGroupRoundTrip(t *testing.T) {
	a := testutil.Resource("a", testutil.Span(testutil.TraceID(1), 1, "x"), testutil.Span(testutil.TraceID(2), 2, "y"))
	b := testutil.Resource("b", testutil.Span(testutil.TraceID(3), 3, "z"))
	orig := []*tracepb.ResourceSpans{a, b}
	grouped := spans.Group(spans.Flatten(orig))
	if !proto.Equal(&coltracepb.ExportTraceServiceRequest{ResourceSpans: orig}, &coltracepb.ExportTraceServiceRequest{ResourceSpans: grouped}) {
		t.Fatal("Flatten→Group should reproduce the request")
	}
}
