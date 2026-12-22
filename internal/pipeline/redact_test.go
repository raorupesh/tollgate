package pipeline

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"unicode/utf8"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/telemetry"
	"github.com/raorupesh/tollgate/internal/testutil"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newTestRedactor(t testing.TB, mutate ...func(*config.RedactionConfig)) *Redactor {
	t.Helper()
	cfg := config.Default().Redaction
	for _, m := range mutate {
		m(&cfg)
	}
	r, err := NewRedactor(cfg, telemetry.NewMetrics(), discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// PII strings that must never survive redaction anywhere in a span.
var piiSamples = []string{
	"alice@example.com",
	"bob.smith+tag@mail.co.uk",
	"4111 1111 1111 1111", // Visa test card
	"5500-0000-0000-0004", // Mastercard test card
	"378282246310005",     // Amex test card
	"6011111111111117",    // Discover test card
	"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
	"Bearer abc123.def456-ghi789",
}

func TestNoPIISurvivesRedaction(t *testing.T) {
	r := newTestRedactor(t)
	for _, pii := range piiSamples {
		t.Run(pii[:min(len(pii), 20)], func(t *testing.T) {
			text := "user said: " + pii + " (end)"
			tid := testutil.TraceID(1)
			sp := testutil.Span(tid, 1, "GET /u/"+pii, testutil.WithError(),
				testutil.WithAttrs(testutil.Str("free.text", text)),
			)
			sp.Status.Message = "failed for " + pii
			sp.Events = []*tracepb.Span_Event{{Name: "log " + pii, Attributes: []*commonpb.KeyValue{testutil.Str("msg", text)}}}
			sp.Links = []*tracepb.Span_Link{{Attributes: []*commonpb.KeyValue{testutil.Str("l", text)}}}
			// Nested kvlist and array values.
			sp.Attributes = append(sp.Attributes, &commonpb.KeyValue{Key: "nested", Value: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
					{Key: "inner", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{
						Values: []*commonpb.AnyValue{{Value: &commonpb.AnyValue_StringValue{StringValue: text}}},
					}}}},
				}}},
			}})
			rs := testutil.Resource("svc", sp)
			rs.Resource.Attributes = append(rs.Resource.Attributes, testutil.Str("host.owner", pii))
			r.Process([]*tracepb.ResourceSpans{rs})

			dump := rs.String()
			if strings.Contains(dump, pii) {
				t.Fatalf("PII %q survived redaction:\n%s", pii, dump)
			}
		})
	}
}

func TestKeyRules(t *testing.T) {
	r := newTestRedactor(t)
	sp := testutil.Span(testutil.TraceID(1), 1, "op", testutil.WithAttrs(
		testutil.Str("http.request.header.authorization", "Basic dXNlcjpwYXNz"),
		testutil.Str("http.request.header.cookie", "session=abc"),
		testutil.Str("user.email", "carol@example.org"),
		testutil.Str("http.route", "/cart"),
	))
	r.Process([]*tracepb.ResourceSpans{testutil.Resource("svc", sp)})
	got := map[string]string{}
	for _, kv := range sp.Attributes {
		got[kv.Key] = kv.Value.GetStringValue()
	}
	if _, ok := got["http.request.header.authorization"]; ok {
		t.Error("authorization header should be dropped")
	}
	if _, ok := got["http.request.header.cookie"]; ok {
		t.Error("cookie header should be dropped")
	}
	if !strings.HasPrefix(got["user.email"], hashPrefix) || strings.Contains(got["user.email"], "carol") {
		t.Errorf("user.email should be hashed, got %q", got["user.email"])
	}
	if got["http.route"] != "/cart" {
		t.Error("unrelated attributes must be untouched")
	}
}

func TestHashIsStableAndKeyed(t *testing.T) {
	t.Setenv("TG_HASH_KEY", "0123456789abcdef0123")
	mk := func() string {
		r := newTestRedactor(t, func(c *config.RedactionConfig) { c.HashKeyEnv = "TG_HASH_KEY" })
		sp := testutil.Span(testutil.TraceID(1), 1, "op", testutil.WithAttrs(testutil.Str("user.email", "dave@example.com")))
		r.Process([]*tracepb.ResourceSpans{testutil.Resource("svc", sp)})
		return sp.Attributes[0].Value.GetStringValue()
	}
	a, b := mk(), mk()
	if a != b {
		t.Errorf("same key should give same hash: %s vs %s", a, b)
	}
	t.Setenv("TG_HASH_KEY", "a-different-key-entirely")
	if c := mk(); c == a {
		t.Error("different key should give a different hash")
	}
}

func TestGenAIActions(t *testing.T) {
	long := strings.Repeat("prompt text ", 100) + "contact me at eve@example.com"
	for _, tc := range []struct {
		action string
		check  func(t *testing.T, kv *commonpb.KeyValue, found bool)
	}{
		{"drop", func(t *testing.T, _ *commonpb.KeyValue, found bool) {
			if found {
				t.Error("should be dropped")
			}
		}},
		{"redact", func(t *testing.T, kv *commonpb.KeyValue, found bool) {
			if !found || kv.Value.GetStringValue() != redactedMarker {
				t.Errorf("should be %s", redactedMarker)
			}
		}},
		{"truncate", func(t *testing.T, kv *commonpb.KeyValue, found bool) {
			s := kv.Value.GetStringValue()
			if !found || len(s) > 64+len(truncatedSuffix) || !strings.HasSuffix(s, truncatedSuffix) {
				t.Errorf("should be truncated to 64 bytes, got %d: %q", len(s), s)
			}
		}},
	} {
		t.Run(tc.action, func(t *testing.T) {
			r := newTestRedactor(t, func(c *config.RedactionConfig) {
				c.GenAI.Action = tc.action
				c.GenAI.MaxLength = 64
			})
			sp := testutil.Span(testutil.TraceID(1), 1, "chat", testutil.WithAttrs(
				testutil.Str("gen_ai.prompt", long),
				testutil.Str("gen_ai.prompt.0.content", long), // legacy indexed form via key pattern
				testutil.Str("gen_ai.request.model", "some-model"),
			))
			r.Process([]*tracepb.ResourceSpans{testutil.Resource("svc", sp)})
			for _, key := range []string{"gen_ai.prompt", "gen_ai.prompt.0.content"} {
				var kv *commonpb.KeyValue
				for _, a := range sp.Attributes {
					if a.Key == key {
						kv = a
					}
				}
				tc.check(t, kv, kv != nil)
			}
			if sp.Attributes[len(sp.Attributes)-1].Value.GetStringValue() != "some-model" {
				t.Error("gen_ai.request.model must be untouched")
			}
		})
	}
}

func TestTruncateDoesNotLeakPartialEmail(t *testing.T) {
	r := newTestRedactor(t, func(c *config.RedactionConfig) {
		c.GenAI.Action = "truncate"
		c.GenAI.MaxLength = 14
	})
	sp := testutil.Span(testutil.TraceID(1), 1, "chat", testutil.WithAttrs(testutil.Str("gen_ai.prompt", "hi alice@example.com")))
	r.Process([]*tracepb.ResourceSpans{testutil.Resource("svc", sp)})
	if s := sp.Attributes[0].Value.GetStringValue(); strings.Contains(s, "alice") {
		t.Fatalf("partial email leaked through truncation: %q", s)
	}
}

func TestDepthLimit(t *testing.T) {
	r := newTestRedactor(t, func(c *config.RedactionConfig) { c.MaxDepth = 2 })
	v := &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "x@example.com"}}
	for range 5 {
		v = &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{v}}}}
	}
	sp := testutil.Span(testutil.TraceID(1), 1, "op", testutil.WithAttrs(&commonpb.KeyValue{Key: "deep", Value: v}))
	r.Process([]*tracepb.ResourceSpans{testutil.Resource("svc", sp)})
	if strings.Contains(sp.String(), "x@example.com") {
		t.Fatal("value beyond max depth must not survive")
	}
	if !strings.Contains(sp.String(), tooDeepMarker) {
		t.Fatal("expected too-deep marker")
	}
}

func TestCustomPatternAndDisabled(t *testing.T) {
	r := newTestRedactor(t, func(c *config.RedactionConfig) {
		c.Patterns.Custom = []config.CustomPattern{{Name: "ssn", Regex: `\b\d{3}-\d{2}-\d{4}\b`}}
	})
	if got := r.String("ssn 123-45-6789 ok"); got != "ssn [REDACTED:ssn] ok" {
		t.Errorf("custom pattern: %q", got)
	}
	off := newTestRedactor(t, func(c *config.RedactionConfig) { c.Enabled = false })
	if got := off.String("alice@example.com"); got != "alice@example.com" {
		t.Error("disabled redactor must not change data")
	}
}

func TestValueDetectorsDoNotOverRedact(t *testing.T) {
	r := newTestRedactor(t)
	for _, s := range []string{
		"took 1734567890123 ms",         // epoch ms (13 digits)
		"order 12345678901234567890123", // long numeric id
		"basic auth is fine",            // the word "basic"
		"the bearer of bad news",        // "bearer" followed by a word is masked; ensure no panic
		"version 1.2.3",
		"user@localhost",      // no TLD
		"0000 0000 0000 0000", // Luhn-valid but all zeros
	} {
		got := r.String(s)
		if s != "the bearer of bad news" && got != s {
			t.Errorf("%q was changed to %q", s, got)
		}
	}
}

func TestRedactionIsIdempotent(t *testing.T) {
	r := newTestRedactor(t)
	for _, pii := range piiSamples {
		once := r.String("x " + pii + " y")
		if twice := r.String(once); twice != once {
			t.Errorf("not idempotent: %q -> %q", once, twice)
		}
	}
}

// FuzzRedact checks redaction never panics, preserves UTF-8 validity, is
// idempotent, and always removes a known secret embedded in arbitrary text.
func FuzzRedact(f *testing.F) {
	for _, s := range append(piiSamples, "", "plain", "a@b.c", "4111111111111111", "5 4111 1111 1111 1111", "\xff\xfe") {
		f.Add(s, uint8(0))
	}
	r := newTestRedactor(f)
	f.Fuzz(func(t *testing.T, s string, which uint8) {
		out := r.String(s)
		if utf8.ValidString(s) && !utf8.ValidString(out) {
			t.Fatalf("valid UTF-8 became invalid: %q -> %q", s, out)
		}
		if again := r.String(out); again != out {
			t.Fatalf("not idempotent: %q -> %q -> %q", s, out, again)
		}
		// The secret may legitimately appear inside s as part of a larger,
		// non-sensitive token (e.g. a 17-digit number containing a card
		// prefix). What must hold: the copy we embed is always removed.
		secret := piiSamples[int(which)%len(piiSamples)]
		embedded := r.String(s + " " + secret + " " + s)
		if got, base := strings.Count(embedded, secret), strings.Count(r.String(s), secret); got > 2*base {
			t.Fatalf("secret %q survived when embedded in %q: %q", secret, s, embedded)
		}
	})
}

func FuzzLuhnCards(f *testing.F) {
	f.Add("4111111111111111")
	f.Add("1234")
	f.Fuzz(func(t *testing.T, s string) {
		for _, rg := range findCards(s) {
			if rg[0] < 0 || rg[1] > len(s) || rg[0] >= rg[1] {
				t.Fatalf("bad range %v for %q", rg, s)
			}
		}
	})
}
