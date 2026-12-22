package receiver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"runtime/debug"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip" // accept gzip-compressed requests
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/tlsutil"
)

type tenantKey struct{}

// GRPCReceiver serves OTLP/gRPC on the TraceService.
type GRPCReceiver struct {
	coltracepb.UnimplementedTraceServiceServer
	srv    *grpc.Server
	ln     net.Listener
	ad     *Admitter
	health *health.Server
	logger *slog.Logger
}

// NewGRPC binds the listener and configures the server.
func NewGRPC(cfg config.GRPCReceiverConfig, maxBytes int64, ad *Admitter, logger *slog.Logger) (*GRPCReceiver, error) {
	tlsCfg, err := tlsutil.ServerConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("grpc receiver: %w", err)
	}
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("grpc receiver: listen %s: %w", cfg.Endpoint, err)
	}
	r := &GRPCReceiver{ln: ln, ad: ad, health: health.NewServer(), logger: logger.With("receiver", "grpc")}
	opts := []grpc.ServerOption{
		// Enforced on the decompressed message, so gzip bombs are bounded.
		grpc.MaxRecvMsgSize(int(min(maxBytes, math.MaxInt32))),
		grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpc.InTapHandle(r.tap),
		grpc.ChainUnaryInterceptor(r.recoverInterceptor),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 5 * time.Minute, Time: 2 * time.Minute, Timeout: 20 * time.Second}),
		grpc.ConnectionTimeout(10 * time.Second),
	}
	if tlsCfg != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	r.srv = grpc.NewServer(opts...)
	coltracepb.RegisterTraceServiceServer(r.srv, r)
	healthpb.RegisterHealthServer(r.srv, r.health)
	return r, nil
}

// Addr returns the bound address.
func (r *GRPCReceiver) Addr() net.Addr { return r.ln.Addr() }

// Start serves in the background.
func (r *GRPCReceiver) Start() {
	r.health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	go func() {
		if err := r.srv.Serve(r.ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			r.logger.Error("grpc server stopped", "error", err)
		}
	}()
}

// Shutdown stops accepting RPCs and waits for in-flight ones, falling back
// to a hard stop when ctx expires.
func (r *GRPCReceiver) Shutdown(ctx context.Context) {
	r.health.Shutdown()
	done := make(chan struct{})
	go func() { r.srv.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		r.srv.Stop()
		<-done
	}
}

// tap authenticates on stream creation, before the request message is
// read or decoded.
func (r *GRPCReceiver) tap(ctx context.Context, info *tap.Info) (context.Context, error) {
	if info.FullMethodName == "/grpc.health.v1.Health/Check" || info.FullMethodName == "/grpc.health.v1.Health/Watch" {
		return ctx, nil
	}
	var header string
	if v := info.Header.Get("authorization"); len(v) > 0 {
		header = v[0]
	}
	tenant, err := r.ad.Authenticate(header)
	if err != nil {
		r.ad.RejectBeforeAdmit("grpc", reasonAuth)
		return nil, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	return context.WithValue(ctx, tenantKey{}, tenant), nil
}

func (r *GRPCReceiver) recoverInterceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if p := recover(); p != nil {
			r.logger.Error("panic in grpc handler", "panic", p, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal error")
		}
	}()
	return h(ctx, req)
}

// Export implements the OTLP TraceService.
func (r *GRPCReceiver) Export(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	tenant, _ := ctx.Value(tenantKey{}).(string)
	if tenant == "" {
		return nil, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	err := r.ad.Admit(tenant, "grpc", req.GetResourceSpans())
	if err == nil {
		r.ad.metrics.Requests.WithLabelValues("grpc", "accepted").Inc()
		return &coltracepb.ExportTraceServiceResponse{}, nil
	}
	var ae *AdmitError
	if !errors.As(err, &ae) {
		return nil, status.Error(codes.Internal, "internal error")
	}
	r.ad.metrics.Requests.WithLabelValues("grpc", ae.Reason).Inc()
	code := codes.ResourceExhausted
	if ae.Reason == reasonDraining {
		code = codes.Unavailable
	}
	// Per the OTLP spec, RESOURCE_EXHAUSTED is retryable only when the
	// server includes RetryInfo, so always attach it.
	st, derr := status.New(code, ae.Msg).WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(ae.RetryAfter)})
	if derr != nil {
		return nil, status.Error(code, ae.Msg)
	}
	return nil, st.Err()
}
