package otlpjson

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/testutil"
)

const sample = `{
 "resourceSpans": [{
  "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
  "scopeSpans": [{
   "scope": {"name": "lib"},
   "spans": [{
    "traceId": "5B8EFFF798038103D269B633813FC60C",
    "spanId": "EEE19B7EC3C1B174",
    "parentSpanId": "",
    "name": "GET /cart",
    "kind": 2,
    "startTimeUnixNano": "1544712660000000000",
    "endTimeUnixNano": 1544712661000000000,
    "status": {"code": 2},
    "links": [{"traceId": "5b8efff798038103d269b633813fc60d", "spanId": "eee19b7ec3c1b175"}],
    "unknownField": true
   }]
  }]
 }]
}`

func TestUnmarshalHexIDs(t *testing.T) {
	req := &coltracepb.ExportTraceServiceRequest{}
	if err := Unmarshal([]byte(sample), req); err != nil {
		t.Fatal(err)
	}
	sp := req.ResourceSpans[0].ScopeSpans[0].Spans[0]
	if got := hex.EncodeToString(sp.TraceId); got != "5b8efff798038103d269b633813fc60c" {
		t.Errorf("trace id = %s", got)
	}
	if got := hex.EncodeToString(sp.SpanId); got != "eee19b7ec3c1b174" {
		t.Errorf("span id = %s", got)
	}
	if len(sp.ParentSpanId) != 0 {
		t.Error("empty parent should decode to empty bytes")
	}
	if sp.Kind != tracepb.Span_SPAN_KIND_SERVER || sp.Status.Code != tracepb.Status_STATUS_CODE_ERROR {
		t.Error("integer enums not decoded")
	}
	if sp.StartTimeUnixNano != 1544712660000000000 || sp.EndTimeUnixNano != 1544712661000000000 {
		t.Error("64-bit ints (string and number forms) not decoded")
	}
	if hex.EncodeToString(sp.Links[0].TraceId) != "5b8efff798038103d269b633813fc60d" {
		t.Error("link trace id not converted")
	}
}

func TestUnmarshalSnakeCase(t *testing.T) {
	in := `{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":"0102030405060708090a0b0c0d0e0f10","span_id":"0102030405060708","name":"x"}]}]}]}`
	req := &coltracepb.ExportTraceServiceRequest{}
	if err := Unmarshal([]byte(in), req); err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(req.ResourceSpans[0].ScopeSpans[0].Spans[0].TraceId) != "0102030405060708090a0b0c0d0e0f10" {
		t.Error("snake_case trace_id not converted")
	}
}

func TestUnmarshalErrors(t *testing.T) {
	for name, in := range map[string]string{
		"bad hex":  `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"zz"}]}]}]}`,
		"too long": `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"` + strings.Repeat("ab", 40) + `"}]}]}]}`,
		"not json": `{`,
		"trailing": `{} {}`,
		"bad type": `{"resourceSpans":"x"}`,
	} {
		if err := Unmarshal([]byte(in), &coltracepb.ExportTraceServiceRequest{}); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	tid := testutil.TraceID(7)
	orig := &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{
		testutil.Resource("svc", testutil.Span(tid, 1, "root", testutil.WithError()), testutil.Span(tid, 2, "child", testutil.WithParent(testutil.SpanID(1)))),
	}}
	b, err := Marshal(orig)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(hex.EncodeToString(tid))) {
		t.Fatalf("marshalled JSON should contain hex trace id: %s", b)
	}
	got := &coltracepb.ExportTraceServiceRequest{}
	if err := Unmarshal(b, got); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(orig, got) {
		t.Fatal("round trip mismatch")
	}
}

// FuzzDecodeOTLPJSON checks the decoder never panics and that anything it
// accepts survives an encode/decode round trip unchanged.
func FuzzDecodeOTLPJSON(f *testing.F) {
	f.Add([]byte(sample))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00","links":[{"spanId":"ff"}]}]}]}]}`))
	f.Add([]byte(`[1,2,3]`))
	f.Fuzz(func(t *testing.T, data []byte) {
		req := &coltracepb.ExportTraceServiceRequest{}
		if err := Unmarshal(data, req); err != nil {
			return
		}
		b, err := Marshal(req)
		if err != nil {
			t.Fatalf("Marshal after successful Unmarshal: %v", err)
		}
		again := &coltracepb.ExportTraceServiceRequest{}
		if err := Unmarshal(b, again); err != nil {
			t.Fatalf("re-Unmarshal: %v\njson: %s", err, b)
		}
		if !proto.Equal(req, again) {
			t.Fatalf("round trip changed the message\njson: %s", b)
		}
	})
}
