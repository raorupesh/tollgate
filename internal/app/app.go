// Package app wires Tollgate's components together and owns their
// lifecycle: ordered startup, hot reload and ordered graceful shutdown.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/raorupesh/tollgate/internal/admin"
	"github.com/raorupesh/tollgate/internal/auth"
	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/exporter"
	"github.com/raorupesh/tollgate/internal/pipeline"
	"github.com/raorupesh/tollgate/internal/receiver"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// Options configures an App beyond the config file.
type Options struct {
	// ConfigPath enables hot reload when non-empty.
	ConfigPath string
	Version    string
	Logger     *slog.Logger
}

// App is a running Tollgate instance.
type App struct {
	opts    Options
	logger  *slog.Logger
	metrics *telemetry.Metrics

	cfgMu sync.Mutex
	cfg   *config.Config

	limiter   *pipeline.RateLimiter
	queue     *pipeline.Queue
	redactor  *pipeline.Redactor
	sampler   *pipeline.TailSampler
	batcher   *pipeline.Batcher
	workers   *pipeline.Workers
	exporters []*exporter.Exporter
	admitter  *receiver.Admitter
	grpc      *receiver.GRPCReceiver
	http      *receiver.HTTPReceiver
	admin     *admin.Server

	hardCtx     context.Context
	hardCancel  context.CancelFunc
	samplerStop chan struct{}
	samplerDone chan struct{}
	watchCancel context.CancelFunc
	watchDone   chan struct{}
	shutdown    sync.Once
}

// New builds every component and binds all listeners, but starts nothing.
func New(cfg *config.Config, opts Options) (a *App, err error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Version == "" {
		opts.Version = "dev"
	}
	a = &App{opts: opts, logger: opts.Logger, cfg: cfg, metrics: telemetry.NewMetrics()}
	a.metrics.BuildInfo.WithLabelValues(opts.Version, runtime.Version()).Set(1)
	var closers []func()
	defer func() {
		if err != nil {
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
			}
		}
	}()

	authn, err := auth.New(cfg.Auth)
	if err != nil {
		return nil, err
	}
	a.warnInsecure(cfg)

	a.limiter = pipeline.NewRateLimiter(cfg.RateLimit)
	a.queue = pipeline.NewQueue(cfg.Pipeline.QueueSize, cfg.Pipeline.QueueMaxSpans, a.metrics)
	if a.redactor, err = pipeline.NewRedactor(cfg.Redaction, a.metrics, a.logger); err != nil {
		return nil, err
	}
	for _, ec := range cfg.Exporters {
		e, err := exporter.New(ec, opts.Version, a.metrics, a.logger)
		if err != nil {
			return nil, err
		}
		closers = append(closers, func() { _ = e.Shutdown() })
		a.exporters = append(a.exporters, e)
	}
	a.batcher = pipeline.NewBatcher(cfg.Batch, exporter.Fanout(a.exporters), a.metrics)
	a.sampler = pipeline.NewTailSampler(cfg.Sampling, a.batcher.Add, a.metrics)
	n := cfg.Pipeline.Workers
	if n == 0 {
		n = runtime.GOMAXPROCS(0)
	}
	a.workers = pipeline.NewWorkers(n, a.queue, a.redactor, a.sampler, a.metrics, a.logger)
	a.admitter = receiver.NewAdmitter(authn, a.limiter, a.queue, a.metrics, cfg.Pipeline.RetryAfter)

	if cfg.Receivers.GRPC.Enabled {
		if a.grpc, err = receiver.NewGRPC(cfg.Receivers.GRPC, cfg.Receivers.MaxRequestBytes, a.admitter, a.logger); err != nil {
			return nil, err
		}
		g := a.grpc
		closers = append(closers, func() { g.Shutdown(context.Background()) })
	}
	if cfg.Receivers.HTTP.Enabled {
		if a.http, err = receiver.NewHTTP(cfg.Receivers.HTTP, cfg.Receivers.MaxRequestBytes, a.admitter, a.logger); err != nil {
			return nil, err
		}
		h := a.http
		closers = append(closers, func() { _ = h.Shutdown(context.Background()) })
	}
	watermark := cfg.Pipeline.ReadyHighWatermark
	if a.admin, err = admin.New(cfg.Admin, a.metrics, func() (bool, string) {
		if a.admitter.Draining() {
			return false, "shutting down"
		}
		if u := a.queue.Utilization(); u > watermark {
			return false, fmt.Sprintf("ingest queue %.0f%% full", u*100)
		}
		return true, ""
	}, a.logger); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *App) warnInsecure(cfg *config.Config) {
	exposed := (cfg.Receivers.GRPC.Enabled && !config.IsLoopback(cfg.Receivers.GRPC.Endpoint)) ||
		(cfg.Receivers.HTTP.Enabled && !config.IsLoopback(cfg.Receivers.HTTP.Endpoint))
	if exposed && !cfg.Auth.Enabled {
		a.logger.Warn("SECURITY: receivers listen on a non-loopback address with authentication disabled; enable auth for anything beyond local development")
	}
	if exposed && !cfg.Receivers.GRPC.TLS.Enabled() && !cfg.Receivers.HTTP.TLS.Enabled() {
		a.logger.Warn("SECURITY: receivers are exposed without TLS; bearer tokens travel in cleartext unless TLS is terminated in front of Tollgate")
	}
	if !config.IsLoopback(cfg.Admin.Endpoint) && cfg.Admin.AuthTokenEnv == "" {
		a.logger.Warn("SECURITY: admin endpoint is exposed without authentication", "endpoint", cfg.Admin.Endpoint)
	}
	if cfg.Admin.Pprof {
		a.logger.Warn("SECURITY: pprof is enabled; profiles can reveal memory contents")
	}
	for _, e := range cfg.Exporters {
		if e.TLS.InsecureSkipVerify {
			a.logger.Warn("SECURITY: exporter skips TLS certificate verification", "exporter", e.Name)
		}
	}
}

// Start launches the pipeline from the back (exporters) to the front
// (receivers), so that nothing accepts data before its consumer runs.
func (a *App) Start() {
	a.hardCtx, a.hardCancel = context.WithCancel(context.Background())
	for _, e := range a.exporters {
		e.Start(a.hardCtx)
	}
	go a.batcher.Run(a.hardCtx)
	a.samplerStop, a.samplerDone = make(chan struct{}), make(chan struct{})
	go func() { a.sampler.Run(a.hardCtx, a.samplerStop); close(a.samplerDone) }()
	a.workers.Start(a.hardCtx)
	a.admin.Start()
	if a.grpc != nil {
		a.grpc.Start()
	}
	if a.http != nil {
		a.http.Start()
	}
	if a.opts.ConfigPath != "" {
		a.startWatcher()
	}
	a.logger.Info("tollgate started", "version", a.opts.Version,
		"grpc", addrString(a.GRPCAddr()), "http", addrString(a.HTTPAddr()), "admin", addrString(a.AdminAddr()),
		"exporters", len(a.exporters))
}

func (a *App) startWatcher() {
	hash, err := config.HashFile(a.opts.ConfigPath)
	if err != nil {
		a.logger.Warn("config hot reload disabled", "error", err)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.watchCancel, a.watchDone = cancel, make(chan struct{})
	w := config.NewWatcher(a.opts.ConfigPath, hash, 0, a.Reload, a.logger, func(ok bool) {
		if ok {
			a.metrics.ConfigReloads.WithLabelValues("success").Inc()
		} else {
			a.metrics.ConfigReloads.WithLabelValues("failure").Inc()
		}
	})
	go func() {
		defer close(a.watchDone)
		if err := w.Run(ctx); err != nil {
			a.logger.Warn("config watcher stopped", "error", err)
		}
	}()
}

// Reload applies the hot-reloadable sections of cfg (rate_limit, redaction,
// sampling). Changes to other sections are logged and need a restart.
func (a *App) Reload(cfg *config.Config) error {
	a.cfgMu.Lock()
	defer a.cfgMu.Unlock()
	if err := a.redactor.Update(cfg.Redaction); err != nil {
		return err
	}
	a.limiter.Update(cfg.RateLimit)
	a.sampler.Update(cfg.Sampling)

	old := a.cfg
	var restart []string
	for name, pair := range map[string][2]any{
		"receivers": {old.Receivers, cfg.Receivers}, "auth": {old.Auth, cfg.Auth}, "admin": {old.Admin, cfg.Admin},
		"pipeline": {old.Pipeline, cfg.Pipeline}, "batch": {old.Batch, cfg.Batch}, "exporters": {old.Exporters, cfg.Exporters},
		"log": {old.Log, cfg.Log}, "shutdown_timeout": {old.ShutdownTimeout, cfg.ShutdownTimeout},
	} {
		if !reflect.DeepEqual(pair[0], pair[1]) {
			restart = append(restart, name)
		}
	}
	if old.Sampling.Shards != cfg.Sampling.Shards {
		restart = append(restart, "sampling.shards") // the sampler's shard count is fixed at startup
	}
	if len(restart) > 0 {
		a.logger.Warn("config sections changed that require a restart to take effect", "sections", strings.Join(restart, ","))
	}
	merged := *old
	merged.RateLimit, merged.Redaction, merged.Sampling = cfg.RateLimit, cfg.Redaction, cfg.Sampling
	a.cfg = &merged
	return nil
}

// Shutdown drains the pipeline front to back. When ctx expires, in-flight
// work is abandoned: exporters spill to disk if they have a disk queue,
// otherwise the remaining spans are counted as dropped.
func (a *App) Shutdown(ctx context.Context) error {
	var err error
	a.shutdown.Do(func() { err = a.doShutdown(ctx) })
	return err
}

func (a *App) doShutdown(ctx context.Context) error {
	a.logger.Info("shutting down: draining pipeline")
	a.admitter.StartDraining()
	stopHard := context.AfterFunc(ctx, func() {
		a.logger.Warn("shutdown deadline reached; abandoning in-flight work")
		a.hardCancel()
	})
	defer stopHard()

	if a.watchCancel != nil {
		a.watchCancel()
		<-a.watchDone
	}
	var wg sync.WaitGroup
	var errs []error
	var mu sync.Mutex
	if a.grpc != nil {
		wg.Go(func() { a.grpc.Shutdown(ctx) })
	}
	if a.http != nil {
		wg.Go(func() {
			if err := a.http.Shutdown(ctx); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	a.queue.Close()
	a.workers.Wait()
	close(a.samplerStop)
	<-a.samplerDone
	if err := a.sampler.Flush(a.hardCtx); err != nil {
		errs = append(errs, fmt.Errorf("sampler flush: %w", err))
	}
	a.batcher.Close()
	<-a.batcher.Done()
	for _, e := range a.exporters {
		if err := e.Shutdown(); err != nil {
			errs = append(errs, fmt.Errorf("exporter %s: %w", e.Name(), err))
		}
	}
	a.hardCancel()
	// The admin server goes last so /metrics stays scrapeable while draining.
	adminCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := a.admin.Shutdown(adminCtx); err != nil {
		errs = append(errs, err)
	}
	a.logger.Info("shutdown complete")
	return errors.Join(errs...)
}

// Run starts the app, blocks until ctx is cancelled, then shuts down
// within the configured shutdown_timeout.
func (a *App) Run(ctx context.Context) error {
	a.Start()
	<-ctx.Done()
	a.cfgMu.Lock()
	timeout := a.cfg.ShutdownTimeout
	a.cfgMu.Unlock()
	sctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return a.Shutdown(sctx)
}

// Metrics returns the metrics registry holder.
func (a *App) Metrics() *telemetry.Metrics { return a.metrics }

// GRPCAddr returns the gRPC receiver address (nil if disabled).
func (a *App) GRPCAddr() net.Addr {
	if a.grpc == nil {
		return nil
	}
	return a.grpc.Addr()
}

// HTTPAddr returns the HTTP receiver address (nil if disabled).
func (a *App) HTTPAddr() net.Addr {
	if a.http == nil {
		return nil
	}
	return a.http.Addr()
}

// AdminAddr returns the admin server address.
func (a *App) AdminAddr() net.Addr { return a.admin.Addr() }

func addrString(a net.Addr) string {
	if a == nil {
		return "disabled"
	}
	return a.String()
}
