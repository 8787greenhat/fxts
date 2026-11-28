// Package debug is a process's operational surface: liveness, readiness,
// Prometheus metrics and pprof on one port.
//
// There is no request path here that trades. Everything on this port answers a
// question an operator asks when the service is doing something they did not
// expect, which is why it also carries pprof: a loop that stalls is the kind of
// thing you want to profile on a live process rather than reconstruct from a log
// line.
//
// /healthz is deliberately dumb: it answers 200 whenever the process is running,
// with no readiness fields, because the things a liveness check could report are
// either startup requirements — which the process refused to start without
// (fxts_common/docs/adr/0003) — or the market's state, which a restart cannot fix.
// Whatever this body said, someone would eventually depend on it.
//
// /readyz is the opposite: it answers only once the process has said it is ready,
// and that sentence is the service's own, via SetReady.
package debug

import (
	"context"
	"errors"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on DefaultServeMux
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// ready is the process's own statement that its startup gates have passed. It
// starts false on purpose: a process that never says it is ready is not ready, and
// reporting otherwise would make /readyz the endpoint that hides a half-started
// service.
var ready atomic.Bool

// SetReady records that this process has finished what it must do before it is
// useful — the database answered, the Gate confirmed the topics it needs, the
// first snapshot or subscription exists — and is therefore worth sending work to.
//
// A service calls it once, at the end of startup. Passing false again is how a
// service says it has lost something it needs, and it is rare: the failure modes
// here are startup failures, which exit, rather than states a running process
// sits in.
func SetReady(ok bool) { ready.Store(ok) }

// Ready reports the last value SetReady recorded.
func Ready() bool { return ready.Load() }

// Server serves /healthz, /readyz, /metrics and /debug/pprof on one port.
type Server struct {
	addr string
	http *http.Server
}

// New builds the operational server over the caller's registry. The gatherer is
// passed in rather than reached for so the set published here is exactly the set
// the service declared, and so a test can serve a registry of its own.
func New(host, port string, gatherer prometheus.Gatherer) *Server {
	s := &Server{addr: net.JoinHostPort(host, port)}
	mux := http.NewServeMux()

	// A constant 200, not a readiness gate: a process that is running has already
	// passed the checks that matter, and there is nothing left for this to report.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	// Readiness is the one thing here that is the service's to know, so it is the
	// service's to say.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !Ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})

	if gatherer != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
	}

	// pprof lives on DefaultServeMux; mounting that here keeps the two surfaces on
	// one port without sharing a mux.
	mux.Handle("/debug/pprof/", http.DefaultServeMux)

	s.http = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return s
}

// Serve listens until ctx is cancelled, then closes within budget. The listener is
// created here rather than in New so a port collision is reported at startup, by
// the code that can exit, instead of by a goroutine nobody watches.
func (s *Server) Serve(ctx context.Context, budget time.Duration) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	// The address the listener reports, not the one this process asked for: a port
	// written as a service name resolves to a number, and the line an operator
	// reads has to say which number got bound (fxts_common/docs/adr/0006).
	logger.L.Info("debug server listening", "addr", ln.Addr().String())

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

// Addr is the address the server listens on, for logs and tests.
func (s *Server) Addr() string { return s.addr }

// Observe runs f on a fixed interval until ctx is cancelled.
//
// Gauges that nobody sets are indistinguishable from zero, so anything with no
// worker to report it — pool state, cache sizes, consumer lag — needs a ticker of
// its own.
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
