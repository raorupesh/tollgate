package pipeline

import (
	"errors"
	"testing"
	"time"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

func TestQueueBounds(t *testing.T) {
	q := NewQueue(2, 100, telemetry.NewMetrics())
	if err := q.TryPut(&Request{SpanCount: 60}); err != nil {
		t.Fatal(err)
	}
	if err := q.TryPut(&Request{SpanCount: 60}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("span bound: got %v", err)
	}
	if err := q.TryPut(&Request{SpanCount: 10}); err != nil {
		t.Fatal(err)
	}
	if err := q.TryPut(&Request{SpanCount: 1}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("count bound: got %v", err)
	}
	if u := q.Utilization(); u != 1 {
		t.Errorf("utilization = %v", u)
	}
	r, ok := q.Get()
	if !ok || r.SpanCount != 60 || q.Spans() != 10 {
		t.Fatal("FIFO / span accounting broken")
	}
	q.Close()
	if err := q.TryPut(&Request{SpanCount: 1}); !errors.Is(err, ErrQueueClosed) {
		t.Fatalf("closed: got %v", err)
	}
	if _, ok := q.Get(); !ok {
		t.Fatal("buffered request must still drain after Close")
	}
	if _, ok := q.Get(); ok {
		t.Fatal("Get after drain should report closed")
	}
}

func rlConfig() config.RateLimitConfig {
	return config.RateLimitConfig{Enabled: true, Key: "tenant", SpansPerSecond: 100, Burst: 100, MaxKeys: 3}
}

func TestRateLimiterAdmitsAndRejects(t *testing.T) {
	rl := NewRateLimiter(rlConfig())
	now := time.Unix(1000, 0)
	rl.now = func() time.Time { return now }
	if _, _, ok := rl.Reserve(map[string]int{"a": 100}); !ok {
		t.Fatal("burst should be admitted")
	}
	_, wait, ok := rl.Reserve(map[string]int{"a": 50})
	if ok {
		t.Fatal("over limit should be rejected")
	}
	if wait < 400*time.Millisecond || wait > 600*time.Millisecond {
		t.Errorf("retry after = %v, want ~500ms", wait)
	}
	if _, _, ok := rl.Reserve(map[string]int{"b": 10}); !ok {
		t.Fatal("other tenants are independent")
	}
	now = now.Add(time.Second)
	if _, _, ok := rl.Reserve(map[string]int{"a": 100}); !ok {
		t.Fatal("tokens should refill")
	}
}

func TestRateLimiterAllOrNothingAndCancel(t *testing.T) {
	rl := NewRateLimiter(rlConfig())
	now := time.Unix(1000, 0)
	rl.now = func() time.Time { return now }
	rl.Reserve(map[string]int{"b": 100}) // drain b
	if _, _, ok := rl.Reserve(map[string]int{"a": 80, "b": 1}); ok {
		t.Fatal("must reject when any key is over limit")
	}
	// a's tokens must have been returned.
	rv, _, ok := rl.Reserve(map[string]int{"a": 100})
	if !ok {
		t.Fatal("rejected reservation must not consume tokens")
	}
	rv.Cancel()
	if _, _, ok := rl.Reserve(map[string]int{"a": 100}); !ok {
		t.Fatal("Cancel must restore tokens")
	}
}

func TestRateLimiterOversizedRequestAndCaps(t *testing.T) {
	rl := NewRateLimiter(rlConfig())
	if _, _, ok := rl.Reserve(map[string]int{"a": 1_000_000}); !ok {
		t.Fatal("a request larger than burst should be charged the burst, not starved forever")
	}
	for _, k := range []string{"x", "y", "z", "w"} {
		rl.Reserve(map[string]int{k: 1})
	}
	if rl.Keys() > 3 {
		t.Fatalf("limiter map grew to %d keys", rl.Keys())
	}
}

func TestRateLimiterOverridesAndUpdate(t *testing.T) {
	cfg := rlConfig()
	cfg.Overrides = map[string]config.RateOverride{"vip": {SpansPerSecond: 1000, Burst: 1000}}
	rl := NewRateLimiter(cfg)
	if _, _, ok := rl.Reserve(map[string]int{"vip": 1000}); !ok {
		t.Fatal("override not applied")
	}
	cfg.Enabled = false
	rl.Update(cfg)
	if _, _, ok := rl.Reserve(map[string]int{"vip": 1_000_000}); !ok {
		t.Fatal("disabled limiter should admit everything")
	}
}
