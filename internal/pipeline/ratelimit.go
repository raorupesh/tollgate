package pipeline

import (
	"container/list"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/raorupesh/tollgate/internal/config"
)

// RateLimiter enforces token buckets per tenant or per service.name.
//
// A request is admitted only if every key it touches has enough tokens;
// otherwise all reservations are cancelled and the caller gets the longest
// wait as a Retry-After hint. The number of buckets is capped with LRU
// eviction because service.name is attacker-controlled.
type RateLimiter struct {
	mu  sync.Mutex
	cfg config.RateLimitConfig
	m   map[string]*list.Element
	lru *list.List // front = most recently used
	now func() time.Time
}

type limiterEntry struct {
	key string
	lim *rate.Limiter
}

// NewRateLimiter builds a limiter from config.
func NewRateLimiter(cfg config.RateLimitConfig) *RateLimiter {
	return &RateLimiter{cfg: cfg, m: map[string]*list.Element{}, lru: list.New(), now: time.Now}
}

// KeyMode returns "tenant" or "service".
func (r *RateLimiter) KeyMode() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg.Key
}

// Enabled reports whether limits are enforced.
func (r *RateLimiter) Enabled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg.Enabled
}

// Update applies a new config (hot reload). Existing buckets keep their
// current token level but get the new rate and burst.
func (r *RateLimiter) Update(cfg config.RateLimitConfig) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cfg = cfg
	for k, el := range r.m {
		lim, burst := r.limitFor(k)
		e := el.Value.(*limiterEntry)
		e.lim.SetLimit(lim)
		e.lim.SetBurst(burst)
	}
	for r.lru.Len() > cfg.MaxKeys && cfg.MaxKeys > 0 {
		r.evictOldest()
	}
}

// Reservation is an admitted set of token reservations. Cancel returns the
// tokens (used when a later admission step, such as the queue, rejects).
type Reservation struct {
	res []*rate.Reservation
	now time.Time
}

// Cancel restores the reserved tokens.
func (rv *Reservation) Cancel() {
	if rv == nil {
		return
	}
	for _, r := range rv.res {
		r.CancelAt(rv.now)
	}
}

// Reserve takes n tokens from every key in counts. On success it returns a
// Reservation; otherwise ok is false and retryAfter is the time until the
// slowest bucket would have enough tokens.
func (r *RateLimiter) Reserve(counts map[string]int) (rv *Reservation, retryAfter time.Duration, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.cfg.Enabled {
		return nil, 0, true
	}
	now := r.now()
	rv = &Reservation{now: now}
	ok = true
	for key, n := range counts {
		lim := r.get(key)
		// A request larger than the burst could never be admitted; charge
		// it the full burst instead so huge batches are slowed, not starved.
		if b := lim.Burst(); n > b {
			n = b
		}
		res := lim.ReserveN(now, n)
		if !res.OK() {
			ok = false
			if retryAfter < time.Second {
				retryAfter = time.Second
			}
			continue
		}
		if d := res.DelayFrom(now); d > 0 {
			ok = false
			res.CancelAt(now)
			if d > retryAfter {
				retryAfter = d
			}
			continue
		}
		rv.res = append(rv.res, res)
	}
	if !ok {
		rv.Cancel()
		return nil, retryAfter, false
	}
	return rv, 0, true
}

// Keys returns the number of tracked buckets.
func (r *RateLimiter) Keys() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lru.Len()
}

func (r *RateLimiter) get(key string) *rate.Limiter {
	if el, ok := r.m[key]; ok {
		r.lru.MoveToFront(el)
		return el.Value.(*limiterEntry).lim
	}
	lim, burst := r.limitFor(key)
	e := &limiterEntry{key: key, lim: rate.NewLimiter(lim, burst)}
	r.m[key] = r.lru.PushFront(e)
	for r.lru.Len() > r.cfg.MaxKeys && r.cfg.MaxKeys > 0 {
		r.evictOldest()
	}
	return e.lim
}

func (r *RateLimiter) evictOldest() {
	el := r.lru.Back()
	if el == nil {
		return
	}
	r.lru.Remove(el)
	delete(r.m, el.Value.(*limiterEntry).key)
}

func (r *RateLimiter) limitFor(key string) (rate.Limit, int) {
	if o, ok := r.cfg.Overrides[key]; ok {
		return rate.Limit(o.SpansPerSecond), o.Burst
	}
	return rate.Limit(r.cfg.SpansPerSecond), r.cfg.Burst
}
