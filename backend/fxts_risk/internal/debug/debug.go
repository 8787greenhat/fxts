// Package debug is the process's operational surface: liveness, Prometheus
// metrics and pprof on one port.
//
// There is no request path here that trades. Everything on this port answers a
// question an operator asks when the service is doing something they did not
// expect, which is why it carries pprof: an evaluation loop that stalls is the
// kind of thing you want to profile on a live process rather than reconstruct
// from a log line.
//
// /healthz is deliberately dumb. It answers 200 whenever the process is running,
// with no readiness fields: the things a readiness endpoint would report are
// startup requirements here (docs/adr/0005), and the rest lives in /metrics.
// Whatever this body said, someone would eventually depend on it.
package debug

import (
	"context"
	"errors"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on DefaultServeMux
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"fxts_risk/internal/logger"
)

// Server serves /healthz, /metrics and /debug/pprof.
type Server struct {
	addr string
	http *http.Server
}

func New(host, port string) *Server {
	s := &Server{addr: net.JoinHostPort(host, port)}
	mux := http.NewServeMux()

	// A constant 200, not a readiness gate. A risk engine that is up has already
	// passed the checks that matter — the database answered, the topics exist,
	// the snapshot loaded — so there is nothing left for this to report. Stale
	// quotes and Unpriced accounts are the market's state, not this process's
	// health, and a restart would not fix either.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	mux.Handle("GET /metrics", promhttp.HandlerFor(Registry, promhttp.HandlerOpts{}))

	// pprof lives on DefaultServeMux; mounting that here keeps the two surfaces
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
