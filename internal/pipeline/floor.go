package pipeline

import (
	"math"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
)

// floorPolicy guarantees Causeway a minimum number of kept candidate spans
// (SERVER/CONSUMER by default) per (service, minute), independent of the
// probabilistic sampling rate.
//
// Choosing "the first N spans of each minute" would bias the floor towards
// the start of every minute. Instead each candidate is kept with
// probability
//
//	(min - kept) / estimatedRemainingCandidatesThisMinute
//
// which is Knuth's selection sampling (Algorithm S): exact uniform sampling
// when the remaining count is known. We estimate it from an EWMA of
// previous minutes' candidate counts. Because the estimate can be wrong, a
// pacing rule forces a keep whenever the bucket falls a full slot behind
// round(min × progress-through-minute), so the floor is still met when
// traffic suddenly drops. Services with fewer candidates than the floor
// keep all of them.
type floorPolicy struct {
	cfg     config.FloorPolicy
	kinds   map[tracepb.Span_SpanKind]bool
	buckets map[floorKey]*floorBucket
	est     map[string]float64 // EWMA candidates per minute, per service
	lastMin int64
}

type floorKey struct {
	service string
	minute  int64
}

type floorBucket struct {
	seen, kept int
}

// ewmaAlpha weights the newest minute in the traffic estimate.
const ewmaAlpha = 0.5

// floorLateMinutes is how long a minute bucket stays open for late spans.
const floorLateMinutes = 2

func newFloorPolicy(cfg config.FloorPolicy) *floorPolicy {
	f := &floorPolicy{buckets: map[floorKey]*floorBucket{}, est: map[string]float64{}}
	f.update(cfg)
	return f
}

func (f *floorPolicy) update(cfg config.FloorPolicy) {
	f.cfg = cfg
	f.kinds = map[tracepb.Span_SpanKind]bool{}
	for _, k := range cfg.SpanKinds {
		if v, ok := tracepb.Span_SpanKind_value["SPAN_KIND_"+k]; ok {
			f.kinds[tracepb.Span_SpanKind(v)] = true
		}
	}
}

type floorCand struct {
	key      floorKey
	progress float64
}

// consider records the trace's candidate spans and reports whether the
// floor wants the trace kept. alreadyKept says another policy keeps it
// anyway (its candidates still count towards the floor).
func (f *floorPolicy) consider(trace []spans.Span, alreadyKept bool, now time.Time, rnd func() float64) bool {
	f.sweep(now)
	var cands []floorCand
	for _, s := range trace {
		if !f.kinds[s.Span.GetKind()] {
			continue
		}
		t := spanStart(s.Span, now)
		minute := t.Unix() / 60
		progress := float64(t.UnixNano()-minute*60*int64(time.Second)) / float64(time.Minute)
		cands = append(cands, floorCand{key: floorKey{s.Resource.Service, minute}, progress: progress})
	}
	if len(cands) == 0 {
		return false
	}
	min := f.cfg.MinSpansPerMinute
	want := false
	if !alreadyKept {
		for _, c := range cands {
			b := f.bucket(c.key)
			if b == nil || b.kept >= min {
				continue
			}
			// Pacing: behind schedule by a full slot → keep.
			if b.kept < int(math.Floor(float64(min)*c.progress+0.5)) {
				want = true
				break
			}
			est, ok := f.est[c.key.service]
			if !ok || est <= 0 {
				want = true // no history yet: be greedy until the floor is met
				break
			}
			remaining := math.Max(1, est-float64(b.seen))
			remaining = math.Min(remaining, math.Max(1, est*(1-c.progress)))
			if rnd() < float64(min-b.kept)/remaining {
				want = true
				break
			}
		}
	}
	keep := alreadyKept || want
	for _, c := range cands {
		if b := f.bucket(c.key); b != nil {
			b.seen++
			if keep {
				b.kept++
			}
		}
	}
	return want
}

// bucket returns (creating if needed) the bucket for key, or nil when the
// bucket table is full (service.name is attacker-controlled).
func (f *floorPolicy) bucket(k floorKey) *floorBucket {
	if b, ok := f.buckets[k]; ok {
		return b
	}
	if len(f.buckets) >= f.cfg.MaxServices*(floorLateMinutes+1) {
		return nil
	}
	b := &floorBucket{}
	f.buckets[k] = b
	return b
}

// sweep closes minute buckets older than the late window and folds their
// candidate counts into the per-service traffic estimate.
func (f *floorPolicy) sweep(now time.Time) {
	cur := now.Unix() / 60
	if cur == f.lastMin {
		return
	}
	f.lastMin = cur
	for k, b := range f.buckets {
		if k.minute >= cur-floorLateMinutes {
			continue
		}
		if prev, ok := f.est[k.service]; ok {
			f.est[k.service] = ewmaAlpha*float64(b.seen) + (1-ewmaAlpha)*prev
		} else if len(f.est) < f.cfg.MaxServices {
			f.est[k.service] = float64(b.seen)
		}
		delete(f.buckets, k)
	}
}

// spanStart returns the span start time, falling back to now for missing
// or implausible timestamps (clock skew must not create unbounded buckets).
func spanStart(s *tracepb.Span, now time.Time) time.Time {
	ns := s.GetStartTimeUnixNano()
	if ns == 0 || ns > math.MaxInt64 {
		return now
	}
	t := time.Unix(0, int64(ns))
	if t.Before(now.Add(-time.Hour)) || t.After(now.Add(5*time.Minute)) {
		return now
	}
	return t
}
