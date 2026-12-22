// Package receiver implements the OTLP/gRPC and OTLP/HTTP trace receivers.
//
// Both transports share one admission path, in this order:
//
//	authenticate → size limit → decode → rate limit → enqueue
//
// Authentication runs before decoding, so unauthenticated clients cannot
// make the gateway spend CPU on parsing. Every rejection that a client can
// fix by waiting is reported as retryable with a Retry-After hint, as the
// OTLP specification requires.
package receiver

import (
	"errors"
	"sync/atomic"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/auth"
	"github.com/raorupesh/tollgate/internal/pipeline"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// Rejection reasons (metric label values).
const (
	reasonAuth      = "unauthenticated"
	reasonTooLarge  = "too_large"
	reasonDecode    = "decode_error"
	reasonRateLimit = "rate_limited"
	reasonQueueFull = "queue_full"
	reasonDraining  = "shutting_down"
	reasonBadMedia  = "unsupported_media"
)

// AdmitError is a rejection carrying a retry hint.
type AdmitError struct {
	Reason     string
	Retryable  bool
	RetryAfter time.Duration
	Msg        string
}

func (e *AdmitError) Error() string { return e.Msg }

// Admitter is the shared admission stage.
type Admitter struct {
	auth       *auth.Authenticator
	limiter    *pipeline.RateLimiter
	queue      *pipeline.Queue
	metrics    *telemetry.Metrics
	retryAfter time.Duration
	draining   atomic.Bool
	tenants    map[string]bool
}

// NewAdmitter wires the admission stage.
func NewAdmitter(a *auth.Authenticator, l *pipeline.RateLimiter, q *pipeline.Queue, m *telemetry.Metrics, retryAfter time.Duration) *Admitter {
	ad := &Admitter{auth: a, limiter: l, queue: q, metrics: m, retryAfter: retryAfter, tenants: map[string]bool{auth.DefaultTenant: true}}
	for _, t := range a.Tenants() {
		ad.tenants[t] = true
	}
	return ad
}

// Authenticate validates an Authorization header value.
func (a *Admitter) Authenticate(header string) (string, error) {
	return a.auth.Authenticate(header)
}

// StartDraining makes every further request fail with a retryable
// "unavailable" error so clients move to another replica during shutdown.
func (a *Admitter) StartDraining() { a.draining.Store(true) }

// Draining reports whether shutdown has begun.
func (a *Admitter) Draining() bool { return a.draining.Load() }

// Admit applies rate limits and enqueues the request.
func (a *Admitter) Admit(tenant, transport string, rss []*tracepb.ResourceSpans) error {
	n := spans.Count(rss)
	a.metrics.SpansReceived.WithLabelValues(transport).Add(float64(n))
	if a.draining.Load() {
		return a.reject(transport, tenant, n, &AdmitError{Reason: reasonDraining, Retryable: true, RetryAfter: a.retryAfter, Msg: "gateway is shutting down"})
	}
	if n == 0 {
		return nil
	}

	var counts map[string]int
	if a.limiter.KeyMode() == "service" {
		counts = spans.CountByService(rss)
	} else {
		counts = map[string]int{tenant: n}
	}
	res, wait, ok := a.limiter.Reserve(counts)
	if !ok {
		return a.reject(transport, tenant, n, &AdmitError{Reason: reasonRateLimit, Retryable: true, RetryAfter: max(wait, time.Second), Msg: "rate limit exceeded"})
	}
	err := a.queue.TryPut(&pipeline.Request{Tenant: tenant, ResourceSpans: rss, SpanCount: n, Received: time.Now()})
	if err != nil {
		res.Cancel() // the spans were not accepted, give the tokens back
		if errors.Is(err, pipeline.ErrQueueClosed) {
			return a.reject(transport, tenant, n, &AdmitError{Reason: reasonDraining, Retryable: true, RetryAfter: a.retryAfter, Msg: "gateway is shutting down"})
		}
		return a.reject(transport, tenant, n, &AdmitError{Reason: reasonQueueFull, Retryable: true, RetryAfter: a.retryAfter, Msg: "gateway is overloaded, retry later"})
	}
	a.metrics.SpansAccepted.WithLabelValues(transport).Add(float64(n))
	a.metrics.TenantSpans.WithLabelValues(a.tenantLabel(tenant), "accepted").Add(float64(n))
	return nil
}

// RejectBeforeAdmit records a rejection that happened before Admit (auth,
// size, decode) for metrics.
func (a *Admitter) RejectBeforeAdmit(transport, reason string) {
	a.metrics.SpansRejected.WithLabelValues(transport, reason).Add(0) // ensure series exists
	a.metrics.Requests.WithLabelValues(transport, reason).Inc()
}

func (a *Admitter) reject(transport, tenant string, n int, e *AdmitError) error {
	a.metrics.SpansRejected.WithLabelValues(transport, e.Reason).Add(float64(n))
	a.metrics.TenantSpans.WithLabelValues(a.tenantLabel(tenant), e.Reason).Add(float64(n))
	return e
}

// tenantLabel bounds the tenant label to configured tenants.
func (a *Admitter) tenantLabel(t string) string {
	if a.tenants[t] {
		return t
	}
	return "other"
}
