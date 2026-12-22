package exporter

import (
	"context"
	"strings"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip" // registers the gzip compressor
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/tlsutil"
)

type grpcSender struct {
	conn    *grpc.ClientConn
	client  coltracepb.TraceServiceClient
	md      metadata.MD
	timeout time.Duration
	callOps []grpc.CallOption
}

func newGRPCSender(cfg config.ExporterConfig, version string) (*grpcSender, error) {
	var creds credentials.TransportCredentials
	if cfg.TLS.Insecure {
		creds = insecure.NewCredentials()
	} else {
		tlsCfg, err := tlsutil.ClientConfig(cfg.TLS)
		if err != nil {
			return nil, err
		}
		creds = credentials.NewTLS(tlsCfg)
	}
	conn, err := grpc.NewClient(cfg.Endpoint,
		grpc.WithTransportCredentials(creds),
		grpc.WithUserAgent("tollgate/"+version),
	)
	if err != nil {
		return nil, err
	}
	headers, err := buildHeaders(cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	md := metadata.MD{}
	for k, v := range headers {
		md.Set(strings.ToLower(k), v...)
	}
	s := &grpcSender{conn: conn, client: coltracepb.NewTraceServiceClient(conn), md: md, timeout: cfg.Timeout}
	if cfg.Compression == "gzip" {
		s.callOps = append(s.callOps, grpc.UseCompressor("gzip"))
	}
	return s, nil
}

func (s *grpcSender) Send(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if len(s.md) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, s.md)
	}
	_, err := s.client.Export(ctx, req, s.callOps...)
	if err == nil {
		return nil
	}
	return classifyGRPC(err)
}

// classifyGRPC maps a gRPC status to retryability per the OTLP spec:
// CANCELLED, DEADLINE_EXCEEDED, ABORTED, OUT_OF_RANGE, UNAVAILABLE and
// DATA_LOSS are retryable; RESOURCE_EXHAUSTED only when the server sent
// RetryInfo (meaning it can recover); everything else is permanent.
func classifyGRPC(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return retryable("network", 0, err)
	}
	var delay time.Duration
	hasRetryInfo := false
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok && ri.GetRetryDelay() != nil {
			delay = min(ri.GetRetryDelay().AsDuration(), maxServerRetryAfter)
			hasRetryInfo = true
		}
	}
	reason := "grpc_" + strings.ToLower(st.Code().String())
	switch st.Code() {
	case codes.Canceled, codes.DeadlineExceeded, codes.Aborted, codes.OutOfRange, codes.Unavailable, codes.DataLoss:
		return retryable(reason, delay, err)
	case codes.ResourceExhausted:
		if hasRetryInfo {
			return retryable(reason, delay, err)
		}
	}
	return permanent(reason, err)
}

func (s *grpcSender) Close() error { return s.conn.Close() }
