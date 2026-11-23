// Package debug is the process's operational surface: liveness, Prometheus
// metrics and pprof on one port.
//
// It is deliberately not the service's API — there is no request path here that
// trades. Everything on this port answers a question an operator asks when the
// service is doing something they did not expect, which is why it carries pprof:
// at thousands of messages a second the answer to "why is p99 climbing" is a
// CPU profile, not a log line.
package debug

import (
	"context"
	"errors"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on DefaultServeMux
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"fxts_trading/internal/logger"
	"fxts_trading/internal/metrics"
)

// Server serves /healthz, /metrics and /debug/pprof.
//
// Readiness is set by the caller once the service is actually consuming: a
// process that is still connecting to the broker or applying its schema is not
// ready, and an orchestrator that restarts it for being slow makes startup worse.
type Server struct {
	addr  string
	http  *http.Server
	ready atomic.Bool
}

func New(host, port string) *Server {
	s := &Server{addr: net.JoinHostPort(host, port)}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if s.ready.Load() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok\n"))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("starting\n"))
	})

	mux.Handle("GET /metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))

	// pprof lives on DefaultServeMux; mounting that here keeps the two surfaces
	// one port without sharing a mux.
	mux.Handle("/debug/pprof/", http.DefaultServeMux)

	s.http = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return s
}

// SetReady flips the health endpoint.
func (s *Server) SetReady(v bool) { s.ready.Store(v) }

// Serve listens until ctx is cancelled, then closes within budget. The listener is
// created here rather than in New so a port collision is reported at startup, by
// the code that can exit, instead of by a goroutine nobody watches.
func (s *Server) Serve(ctx context.Context, budget time.Duration) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	logger.L.Info("debug server listening", "addr", s.addr)

	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		// The shutdown context is our own, not the caller's: the caller's is
		// already cancelled, and a server that must still answer /metrics for a
		// moment cannot be built on a cancelled context.
		shutCtx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		_ = s.http.Shutdown(shutCtx)
	}()

	if err := s.http.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-done
	return nil
}

// Observe runs f on a fixed interval until ctx is cancelled.
//
// Gauges that nobody sets are indistinguishable from zero, so anything with no
// worker to report it — pool size, cache lengths — needs a ticker of its own.
func Observe(ctx context.Context, interval time.Duration, f func()) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			f()
		}
	}
}
