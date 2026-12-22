// Package otlpjson encodes and decodes OTLP/JSON trace export requests.
//
// OTLP/JSON is protobuf's canonical JSON mapping with two exceptions that
// protojson does not handle: traceId/spanId/parentSpanId are hex strings
// (protojson uses base64 for bytes), and enums are integers. This package
// rewrites ID fields between hex and base64 around protojson.
package otlpjson

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// maxIDLen bounds hex ID strings (trace IDs are 32 hex chars).
const maxIDLen = 64

var unmarshalOpts = protojson.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 100}
var marshalOpts = protojson.MarshalOptions{UseEnumNumbers: true}

// ErrInvalidID is returned when an ID field is not valid hex.
var ErrInvalidID = errors.New("otlpjson: trace/span id is not a valid hex string")

// Unmarshal decodes an OTLP/JSON ExportTraceServiceRequest.
func Unmarshal(data []byte, req *coltracepb.ExportTraceServiceRequest) error {
	var root any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return fmt.Errorf("otlpjson: %w", err)
	}
	if dec.More() {
		return errors.New("otlpjson: trailing data after JSON value")
	}
	if err := walkIDs(root, hexToBase64); err != nil {
		return err
	}
	fixed, err := json.Marshal(root)
	if err != nil {
		return fmt.Errorf("otlpjson: %w", err)
	}
	if err := unmarshalOpts.Unmarshal(fixed, req); err != nil {
		return fmt.Errorf("otlpjson: %w", err)
	}
	return nil
}

// Marshal encodes an ExportTraceServiceRequest as OTLP/JSON.
func Marshal(req *coltracepb.ExportTraceServiceRequest) ([]byte, error) {
	raw, err := marshalOpts.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("otlpjson: %w", err)
	}
	var root any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("otlpjson: %w", err)
	}
	if err := walkIDs(root, base64ToHex); err != nil {
		return nil, err
	}
	return json.Marshal(root)
}

type convertFn func(string) (string, error)

// ID fields, in both lowerCamelCase (canonical) and snake_case (accepted by
// protojson and sent by some clients).
var spanIDFields = []string{"traceId", "trace_id", "spanId", "span_id", "parentSpanId", "parent_span_id"}
var linkIDFields = []string{"traceId", "trace_id", "spanId", "span_id"}

func walkIDs(root any, conv convertFn) error {
	m, ok := root.(map[string]any)
	if !ok {
		return nil // protojson reports the type error
	}
	for _, rs := range arrayField(m, "resourceSpans", "resource_spans") {
		rsm, ok := rs.(map[string]any)
		if !ok {
			continue
		}
		for _, ss := range arrayField(rsm, "scopeSpans", "scope_spans") {
			ssm, ok := ss.(map[string]any)
			if !ok {
				continue
			}
			for _, sp := range arrayField(ssm, "spans") {
				spm, ok := sp.(map[string]any)
				if !ok {
					continue
				}
				if err := convertFields(spm, spanIDFields, conv); err != nil {
					return err
				}
				for _, l := range arrayField(spm, "links") {
					if lm, ok := l.(map[string]any); ok {
						if err := convertFields(lm, linkIDFields, conv); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func arrayField(m map[string]any, names ...string) []any {
	for _, n := range names {
		if v, ok := m[n].([]any); ok {
			return v
		}
	}
	return nil
}

func convertFields(m map[string]any, fields []string, conv convertFn) error {
	for _, f := range fields {
		v, ok := m[f]
		if !ok {
			continue
		}
		s, ok := v.(string)
		if !ok {
			continue // protojson reports the type error
		}
		out, err := conv(s)
		if err != nil {
			return err
		}
		m[f] = out
	}
	return nil
}

func hexToBase64(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	if len(s) > maxIDLen {
		return "", ErrInvalidID
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return "", ErrInvalidID
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func base64ToHex(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return "", fmt.Errorf("otlpjson: invalid base64 id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
