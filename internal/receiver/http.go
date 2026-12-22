package receiver

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/otlpjson"
	"github.com/raorupesh/tollgate/internal/tlsutil"
)

// TracesPath is the OTLP/HTTP traces endpoint.
const TracesPath = "/v1/traces"

const (
	ctProto = "application/x-protobuf"
	ctJSON  = "application/json"
)

var protoUnmarshal = proto.UnmarshalOptions{RecursionLimit: 100}

// HTTPReceiver serves OTLP/HTTP.
type HTTPReceiver struct {
	srv      *http.Server
	ln       net.Listener
	tls      bool
	ad       *Admitter
	maxBytes int64
	logger   *slog.Logger
	bufs     sync.Pool
}

// NewHTTP binds the listener and configures a hardened http.Server.
func NewHTTP(cfg config.HTTPReceiverConfig, maxBytes int64, ad *Admitter, logger *slog.Logger) (*HTTPReceiver, error) {
	tlsCfg, err := tlsutil.ServerConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("http receiver: %w", err)
	}
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("http receiver: listen %s: %w", cfg.Endpoint, err)
	}
	r := &HTTPReceiver{ln: ln, tls: tlsCfg != nil, ad: ad, maxBytes: maxBytes, logger: logger.With("receiver", "http")}
	r.bufs.New = func() any { return new(bytes.Buffer) }
	mux := http.NewServeMux()
	mux.HandleFunc(TracesPath, r.handleTraces)
	r.srv = &http.Server{
		Handler:           r.recoverMiddleware(mux),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    64 << 10,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	return r, nil
}

// Addr returns the bound address.
func (r *HTTPReceiver) Addr() net.Addr { return r.ln.Addr() }

// Handler exposes the handler (for tests and benchmarks).
func (r *HTTPReceiver) Handler() http.Handler { return r.srv.Handler }

// Start serves in the background.
func (r *HTTPReceiver) Start() {
	go func() {
		var err error
		if r.tls {
			err = r.srv.ServeTLS(r.ln, "", "")
		} else {
			err = r.srv.Serve(r.ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.logger.Error("http server stopped", "error", err)
		}
	}()
}

// Shutdown stops accepting requests and waits for in-flight ones.
func (r *HTTPReceiver) Shutdown(ctx context.Context) error {
	err := r.srv.Shutdown(ctx)
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return r.srv.Close()
	}
	return err
}

func (r *HTTPReceiver) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		defer func() {
			if p := recover(); p != nil {
				if err, ok := p.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(p)
				}
				r.logger.Error("panic in http handler", "panic", p, "stack", string(debug.Stack()))
				http.Error(w, "internal error", http.StatusInternalServerError)
			}
		}()
		w.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, req)
	})
}

func (r *HTTPReceiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		r.writeError(w, ctProto, http.StatusMethodNotAllowed, codes.Unimplemented, "only POST is supported", 0)
		return
	}

	// 1. Authenticate before touching the body.
	tenant, err := r.ad.Authenticate(req.Header.Get("Authorization"))
	if err != nil {
		r.ad.RejectBeforeAdmit("http", reasonAuth)
		w.Header().Set("WWW-Authenticate", `Bearer realm="tollgate"`)
		r.writeError(w, responseType(req), http.StatusUnauthorized, codes.Unauthenticated, "missing or invalid bearer token", 0)
		return
	}

	// 2. Content negotiation.
	mt, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || (mt != ctProto && mt != ctJSON) {
		r.ad.RejectBeforeAdmit("http", reasonBadMedia)
		r.writeError(w, ctProto, http.StatusUnsupportedMediaType, codes.InvalidArgument,
			"Content-Type must be application/x-protobuf or application/json", 0)
		return
	}
	enc := strings.ToLower(strings.TrimSpace(req.Header.Get("Content-Encoding")))
	if enc != "" && enc != "identity" && enc != "gzip" {
		r.ad.RejectBeforeAdmit("http", reasonBadMedia)
		r.writeError(w, mt, http.StatusUnsupportedMediaType, codes.InvalidArgument, "Content-Encoding must be gzip or identity", 0)
		return
	}

	// 3. Size limits: compressed (MaxBytesReader) and decompressed (LimitReader).
	buf := r.bufs.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= int(r.maxBytes) {
			r.bufs.Put(buf)
		}
	}()
	var body io.Reader = http.MaxBytesReader(w, req.Body, r.maxBytes)
	if enc == "gzip" {
		zr, err := gzip.NewReader(body)
		if err != nil {
			r.ad.RejectBeforeAdmit("http", reasonDecode)
			r.writeError(w, mt, http.StatusBadRequest, codes.InvalidArgument, "invalid gzip body", 0)
			return
		}
		defer zr.Close()
		body = zr
	}
	if _, err := buf.ReadFrom(io.LimitReader(body, r.maxBytes+1)); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			r.ad.RejectBeforeAdmit("http", reasonTooLarge)
			r.writeError(w, mt, http.StatusRequestEntityTooLarge, codes.ResourceExhausted, "request body too large", 0)
			return
		}
		r.ad.RejectBeforeAdmit("http", reasonDecode)
		r.writeError(w, mt, http.StatusBadRequest, codes.InvalidArgument, "could not read request body", 0)
		return
	}
	if int64(buf.Len()) > r.maxBytes {
		r.ad.RejectBeforeAdmit("http", reasonTooLarge)
		r.writeError(w, mt, http.StatusRequestEntityTooLarge, codes.ResourceExhausted, "decompressed request body too large", 0)
		return
	}

	// 4. Decode.
	exp := &coltracepb.ExportTraceServiceRequest{}
	if mt == ctJSON {
		err = otlpjson.Unmarshal(buf.Bytes(), exp)
	} else {
		err = protoUnmarshal.Unmarshal(buf.Bytes(), exp)
	}
	if err != nil {
		r.ad.RejectBeforeAdmit("http", reasonDecode)
		r.writeError(w, mt, http.StatusBadRequest, codes.InvalidArgument, "could not decode OTLP request", 0)
		return
	}

	// 5. Rate limit + enqueue.
	if err := r.ad.Admit(tenant, "http", exp.GetResourceSpans()); err != nil {
		var ae *AdmitError
		if !errors.As(err, &ae) {
			r.writeError(w, mt, http.StatusInternalServerError, codes.Internal, "internal error", 0)
			return
		}
		r.ad.metrics.Requests.WithLabelValues("http", ae.Reason).Inc()
		httpCode, grpcCode := http.StatusTooManyRequests, codes.ResourceExhausted
		if ae.Reason == reasonDraining {
			httpCode, grpcCode = http.StatusServiceUnavailable, codes.Unavailable
		}
		r.writeError(w, mt, httpCode, grpcCode, ae.Msg, ae.RetryAfter)
		return
	}
	r.ad.metrics.Requests.WithLabelValues("http", "accepted").Inc()
	r.writeMessage(w, mt, http.StatusOK, &coltracepb.ExportTraceServiceResponse{})
}

// responseType picks the error encoding from the request Content-Type.
func responseType(req *http.Request) string {
	if mt, _, err := mime.ParseMediaType(req.Header.Get("Content-Type")); err == nil && mt == ctJSON {
		return ctJSON
	}
	return ctProto
}

// writeError writes a google.rpc.Status body as the OTLP spec requires.
func (r *HTTPReceiver) writeError(w http.ResponseWriter, ct string, httpCode int, code codes.Code, msg string, retryAfter time.Duration) {
	if retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(retryAfter.Seconds()))))
	}
	r.writeMessage(w, ct, httpCode, &spb.Status{Code: int32(code), Message: msg}) //nolint:gosec // codes fit int32
}

func (r *HTTPReceiver) writeMessage(w http.ResponseWriter, ct string, httpCode int, m proto.Message) {
	var (
		b   []byte
		err error
	)
	if ct == ctJSON {
		b, err = protojson.Marshal(m)
	} else {
		ct = ctProto
		b, err = proto.Marshal(m)
	}
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(httpCode)
	_, _ = w.Write(b)
}
