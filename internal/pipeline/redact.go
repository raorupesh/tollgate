package pipeline

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// Replacement markers. They contain no characters that any detector
// matches, so redaction is idempotent.
const (
	redactedMarker  = "[REDACTED]"
	tooDeepMarker   = "[REDACTED:too_deep]"
	truncatedSuffix = "…[truncated]"
	hashPrefix      = "hmac-sha256:"
)

type action uint8

const (
	actNone action = iota
	actDrop
	actHash
	actRedact
	actGenAI
)

func parseAction(s string) action {
	switch s {
	case "drop":
		return actDrop
	case "hash":
		return actHash
	case "redact":
		return actRedact
	}
	return actNone
}

type keyRule struct {
	act     action
	counter prometheus.Counter
}

type keyPatternRule struct {
	re *regexp.Regexp
	keyRule
}

type valueDetector struct {
	name      string
	prefilter func(string) bool
	find      func(string) [][2]int
	repl      string
	counter   prometheus.Counter
}

// ruleset is an immutable, compiled form of RedactionConfig.
type ruleset struct {
	enabled       bool
	exact         map[string]keyRule
	patterns      []keyPatternRule
	genaiExact    map[string]bool
	genaiPatterns []*regexp.Regexp
	genaiAction   string
	genaiMax      int
	genaiCounter  prometheus.Counter
	detectors     []valueDetector
	hmacKey       []byte
	maxDepth      int
	deepCounter   prometheus.Counter
}

// Redactor removes sensitive data from spans in place.
type Redactor struct {
	rules   atomic.Pointer[ruleset]
	metrics *telemetry.Metrics
	logger  *slog.Logger
	hmacKey []byte
	keyEnv  string
}

// NewRedactor compiles the rules. The HMAC key comes from cfg.HashKeyEnv;
// if that is unset a random key is generated (hashes are then only stable
// for the life of the process).
func NewRedactor(cfg config.RedactionConfig, m *telemetry.Metrics, logger *slog.Logger) (*Redactor, error) {
	r := &Redactor{metrics: m, logger: logger}
	if err := r.Update(cfg); err != nil {
		return nil, err
	}
	return r, nil
}

// Update compiles and atomically swaps in a new rule set (hot reload).
func (r *Redactor) Update(cfg config.RedactionConfig) error {
	if r.hmacKey == nil || cfg.HashKeyEnv != r.keyEnv {
		key, err := loadHMACKey(cfg.HashKeyEnv, r.logger)
		if err != nil {
			return err
		}
		r.hmacKey, r.keyEnv = key, cfg.HashKeyEnv
	}
	rs, err := compileRules(cfg, r.hmacKey, r.metrics)
	if err != nil {
		return err
	}
	r.rules.Store(rs)
	return nil
}

func loadHMACKey(env string, logger *slog.Logger) ([]byte, error) {
	if env != "" {
		v := os.Getenv(env)
		if len(v) >= 16 {
			return []byte(v), nil
		}
		if v != "" {
			return nil, fmt.Errorf("redaction.hash_key_env: %s must hold at least 16 bytes", env)
		}
		logger.Warn("redaction hash key env var is unset; using a random per-process key", "env", env)
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate hmac key: %w", err)
	}
	return key, nil
}

var (
	emailRe  = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,}`)
	bearerRe = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9\-._~+/]+=*`)
	jwtRe    = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{2,}\.eyJ[A-Za-z0-9_-]{2,}\.[A-Za-z0-9_-]*`)
)

func regexFinder(re *regexp.Regexp) func(string) [][2]int {
	return func(s string) [][2]int {
		idx := re.FindAllStringIndex(s, -1)
		out := make([][2]int, len(idx))
		for i, p := range idx {
			out[i] = [2]int{p[0], p[1]}
		}
		return out
	}
}

// containsFold reports whether s contains the lowercase ASCII string sub,
// ignoring ASCII case. It does not allocate (strings.ToLower would, on
// every attribute value; this runs on the hot path).
func containsFold(s, sub string) bool {
	n := len(sub)
	for i := 0; i+n <= len(s); i++ {
		j := 0
		for j < n {
			c := s[i+j]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != sub[j] {
				break
			}
			j++
		}
		if j == n {
			return true
		}
	}
	return false
}

func compileRules(cfg config.RedactionConfig, key []byte, m *telemetry.Metrics) (*ruleset, error) {
	rs := &ruleset{enabled: cfg.Enabled, exact: map[string]keyRule{}, genaiExact: map[string]bool{}, hmacKey: key, maxDepth: cfg.MaxDepth}
	if rs.maxDepth <= 0 {
		rs.maxDepth = 16
	}
	rs.deepCounter = m.Redactions.WithLabelValues("max_depth", "redact")
	for _, a := range cfg.Attributes {
		act := parseAction(a.Action)
		if act == actNone {
			return nil, fmt.Errorf("redaction: unknown action %q", a.Action)
		}
		if a.Key != "" {
			rs.exact[a.Key] = keyRule{act: act, counter: m.Redactions.WithLabelValues("attr:"+a.Key, a.Action)}
			continue
		}
		re, err := regexp.Compile(a.KeyPattern)
		if err != nil {
			return nil, fmt.Errorf("redaction: key_pattern %q: %w", a.KeyPattern, err)
		}
		rs.patterns = append(rs.patterns, keyPatternRule{re: re, keyRule: keyRule{act: act, counter: m.Redactions.WithLabelValues("attr_pattern:"+a.KeyPattern, a.Action)}})
	}
	if g := cfg.GenAI; g.Enabled {
		for _, k := range g.Keys {
			rs.genaiExact[k] = true
		}
		for _, p := range g.KeyPatterns {
			re, err := regexp.Compile(p)
			if err != nil {
				return nil, fmt.Errorf("redaction: genai key_pattern %q: %w", p, err)
			}
			rs.genaiPatterns = append(rs.genaiPatterns, re)
		}
		rs.genaiAction, rs.genaiMax = g.Action, g.MaxLength
		rs.genaiCounter = m.Redactions.WithLabelValues("genai", g.Action)
	}
	p := cfg.Patterns
	add := func(name string, pre func(string) bool, find func(string) [][2]int) {
		rs.detectors = append(rs.detectors, valueDetector{
			name: name, prefilter: pre, find: find,
			repl:    "[REDACTED:" + name + "]",
			counter: m.Redactions.WithLabelValues("value:"+name, "mask"),
		})
	}
	// Order matters: bearer before jwt (a bearer JWT is masked as one unit).
	if p.BearerToken {
		add("bearer_token", func(s string) bool { return containsFold(s, "bearer") }, regexFinder(bearerRe))
	}
	if p.JWT {
		add("jwt", func(s string) bool { return strings.Contains(s, "eyJ") }, regexFinder(jwtRe))
	}
	if p.Email {
		add("email", func(s string) bool { return strings.IndexByte(s, '@') >= 0 }, regexFinder(emailRe))
	}
	if p.CreditCard {
		add("credit_card", func(s string) bool { return len(s) >= minCardDigits }, findCards)
	}
	for _, c := range p.Custom {
		re, err := regexp.Compile(c.Regex)
		if err != nil {
			return nil, fmt.Errorf("redaction: custom pattern %q: %w", c.Name, err)
		}
		add(c.Name, func(string) bool { return true }, regexFinder(re))
	}
	return rs, nil
}

// Process redacts every request in place.
func (r *Redactor) Process(rss []*tracepb.ResourceSpans) {
	rs := r.rules.Load()
	if rs == nil || !rs.enabled {
		return
	}
	for _, res := range rss {
		if res == nil {
			continue
		}
		if res.Resource != nil {
			res.Resource.Attributes = rs.attrs(res.Resource.Attributes, 0)
		}
		for _, ss := range res.ScopeSpans {
			if ss == nil {
				continue
			}
			if ss.Scope != nil {
				ss.Scope.Attributes = rs.attrs(ss.Scope.Attributes, 0)
			}
			for _, sp := range ss.Spans {
				if sp != nil {
					rs.span(sp)
				}
			}
		}
	}
}

// String applies the value detectors to one string. Exposed for tests and fuzzing.
func (r *Redactor) String(s string) string {
	rs := r.rules.Load()
	if rs == nil || !rs.enabled {
		return s
	}
	return rs.scanString(s)
}

func (rs *ruleset) span(sp *tracepb.Span) {
	sp.Name = rs.scanString(sp.Name)
	sp.Attributes = rs.attrs(sp.Attributes, 0)
	for _, ev := range sp.Events {
		if ev == nil {
			continue
		}
		ev.Name = rs.scanString(ev.Name)
		ev.Attributes = rs.attrs(ev.Attributes, 0)
	}
	for _, l := range sp.Links {
		if l != nil {
			l.Attributes = rs.attrs(l.Attributes, 0)
		}
	}
	if sp.Status != nil {
		sp.Status.Message = rs.scanString(sp.Status.Message)
	}
}

func (rs *ruleset) keyRule(key string) (keyRule, bool) {
	if kr, ok := rs.exact[key]; ok {
		return kr, true
	}
	for _, p := range rs.patterns {
		if p.re.MatchString(key) {
			return p.keyRule, true
		}
	}
	if rs.genaiExact[key] {
		return keyRule{act: actGenAI, counter: rs.genaiCounter}, true
	}
	for _, re := range rs.genaiPatterns {
		if re.MatchString(key) {
			return keyRule{act: actGenAI, counter: rs.genaiCounter}, true
		}
	}
	return keyRule{}, false
}

// attrs filters kvs in place and returns the (possibly shorter) slice.
func (rs *ruleset) attrs(kvs []*commonpb.KeyValue, depth int) []*commonpb.KeyValue {
	out := kvs[:0]
	for _, kv := range kvs {
		if kv == nil {
			continue
		}
		if kr, ok := rs.keyRule(kv.Key); ok {
			act := kr.act
			if act == actGenAI {
				act = genaiToAction(rs.genaiAction)
			}
			kr.counter.Inc()
			switch act {
			case actDrop:
				continue
			case actHash:
				kv.Value = strValue(rs.hash(kv.Value))
			case actRedact:
				kv.Value = strValue(redactedMarker)
			case actGenAI: // truncate
				rs.truncateAny(kv.Value, depth)
			}
			out = append(out, kv)
			continue
		}
		rs.scanAny(kv.Value, depth)
		out = append(out, kv)
	}
	clear(kvs[len(out):]) // release dropped entries for GC
	return out
}

func genaiToAction(a string) action {
	switch a {
	case "drop":
		return actDrop
	case "redact":
		return actRedact
	}
	return actGenAI // truncate
}

func strValue(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

func (rs *ruleset) scanAny(v *commonpb.AnyValue, depth int) {
	if v == nil {
		return
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		x.StringValue = rs.scanString(x.StringValue)
	case *commonpb.AnyValue_ArrayValue:
		if depth+1 > rs.maxDepth {
			rs.deepCounter.Inc()
			v.Value = &commonpb.AnyValue_StringValue{StringValue: tooDeepMarker}
			return
		}
		for _, e := range x.ArrayValue.GetValues() {
			rs.scanAny(e, depth+1)
		}
	case *commonpb.AnyValue_KvlistValue:
		if depth+1 > rs.maxDepth {
			rs.deepCounter.Inc()
			v.Value = &commonpb.AnyValue_StringValue{StringValue: tooDeepMarker}
			return
		}
		if x.KvlistValue != nil {
			x.KvlistValue.Values = rs.attrs(x.KvlistValue.Values, depth+1)
		}
	}
}

// truncateAny shortens every string inside v and then masks detected secrets.
func (rs *ruleset) truncateAny(v *commonpb.AnyValue, depth int) {
	if v == nil {
		return
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		// Scan before truncating: a cut can turn "alice@example.com" into
		// "alice@exam…", which no detector would recognise any more.
		s := rs.scanString(x.StringValue)
		x.StringValue = truncateUTF8(s, rs.genaiMax)
	case *commonpb.AnyValue_BytesValue:
		v.Value = &commonpb.AnyValue_StringValue{StringValue: redactedMarker}
	case *commonpb.AnyValue_ArrayValue, *commonpb.AnyValue_KvlistValue:
		if depth+1 > rs.maxDepth {
			rs.deepCounter.Inc()
			v.Value = &commonpb.AnyValue_StringValue{StringValue: tooDeepMarker}
			return
		}
		if a, ok := x.(*commonpb.AnyValue_ArrayValue); ok {
			for _, e := range a.ArrayValue.GetValues() {
				rs.truncateAny(e, depth+1)
			}
		} else if kl := x.(*commonpb.AnyValue_KvlistValue).KvlistValue; kl != nil {
			for _, kv := range kl.Values {
				if kv != nil {
					rs.truncateAny(kv.Value, depth+1)
				}
			}
		}
	}
}

// truncateUTF8 cuts s to at most max bytes on a rune boundary.
func truncateUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + truncatedSuffix
}

// scanString masks every detector match.
func (rs *ruleset) scanString(s string) string {
	if s == "" {
		return s
	}
	for i := range rs.detectors {
		d := &rs.detectors[i]
		if !d.prefilter(s) {
			continue
		}
		ranges := d.find(s)
		if len(ranges) == 0 {
			continue
		}
		s = replaceRanges(s, ranges, d.repl)
		d.counter.Add(float64(len(ranges)))
	}
	return s
}

func replaceRanges(s string, ranges [][2]int, repl string) string {
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0] < ranges[j][0] })
	var b strings.Builder
	b.Grow(len(s))
	last := 0
	for _, r := range ranges {
		if r[0] < last { // overlapping; already covered
			if r[1] > last {
				last = r[1]
			}
			continue
		}
		b.WriteString(s[last:r[0]])
		b.WriteString(repl)
		last = r[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

// hash returns a keyed, truncated HMAC-SHA256 of the value. A keyed hash
// (not plain SHA-256) is used so low-entropy values such as emails cannot
// be reversed with a dictionary by whoever reads the traces.
func (rs *ruleset) hash(v *commonpb.AnyValue) string {
	mac := hmac.New(sha256.New, rs.hmacKey)
	if s, ok := v.GetValue().(*commonpb.AnyValue_StringValue); ok {
		mac.Write([]byte(s.StringValue))
	} else if v != nil {
		b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(v)
		mac.Write(b)
	}
	return hashPrefix + hex.EncodeToString(mac.Sum(nil)[:16])
}
