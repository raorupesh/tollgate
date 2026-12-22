package pipeline

import (
	"container/list"
	"math"
	"slices"
	"time"

	"github.com/raorupesh/tollgate/internal/config"
)

// latencyTracker keeps a rolling window of root-span durations per service
// and serves a cached percentile. The percentile is recomputed after every
// window/10 observations, which keeps the cost of a decision O(1) amortised
// rather than sorting on every trace. Services are LRU-capped.
type latencyTracker struct {
	cfg   config.LatencyPolicy
	svc   map[string]*list.Element
	order *list.List // front = most recently used
}

type latencyWindow struct {
	service string
	buf     []time.Duration
	next    int
	n       int
	cached  time.Duration
	stale   int // observations since cached was computed
	valid   bool
}

func newLatencyTracker(cfg config.LatencyPolicy) *latencyTracker {
	return &latencyTracker{cfg: cfg, svc: map[string]*list.Element{}, order: list.New()}
}

func (t *latencyTracker) update(cfg config.LatencyPolicy) {
	if cfg.WindowSize != t.cfg.WindowSize {
		t.svc = map[string]*list.Element{}
		t.order.Init()
	}
	t.cfg = cfg
	for t.order.Len() > cfg.MaxServices && cfg.MaxServices > 0 {
		t.evict()
	}
}

// threshold returns the percentile for service, or ok=false while fewer
// than MinSamples durations have been observed.
func (t *latencyTracker) threshold(service string) (time.Duration, bool) {
	el, ok := t.svc[service]
	if !ok {
		return 0, false
	}
	w := el.Value.(*latencyWindow)
	if w.n < t.cfg.MinSamples {
		return 0, false
	}
	if !w.valid || w.stale >= max(1, len(w.buf)/10) {
		sorted := slices.Clone(w.buf[:w.n])
		slices.Sort(sorted)
		idx := int(math.Ceil(t.cfg.Percentile*float64(len(sorted)))) - 1
		idx = min(max(idx, 0), len(sorted)-1)
		w.cached, w.stale, w.valid = sorted[idx], 0, true
	}
	return w.cached, true
}

func (t *latencyTracker) observe(service string, d time.Duration) {
	el, ok := t.svc[service]
	if !ok {
		if t.cfg.WindowSize <= 0 {
			return
		}
		w := &latencyWindow{service: service, buf: make([]time.Duration, t.cfg.WindowSize)}
		el = t.order.PushFront(w)
		t.svc[service] = el
		for t.order.Len() > t.cfg.MaxServices && t.cfg.MaxServices > 0 {
			t.evict()
		}
	} else {
		t.order.MoveToFront(el)
	}
	w := el.Value.(*latencyWindow)
	w.buf[w.next] = d
	w.next = (w.next + 1) % len(w.buf)
	if w.n < len(w.buf) {
		w.n++
	}
	w.stale++
}

func (t *latencyTracker) evict() {
	el := t.order.Back()
	if el == nil {
		return
	}
	t.order.Remove(el)
	delete(t.svc, el.Value.(*latencyWindow).service)
}
