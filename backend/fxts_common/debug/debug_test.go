package debug

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/kurotail/fxts/backend/fxts_common/metrics"
)

// serving starts the real server over a registry of the test's own, on a port nobody
// else holds, and returns its address. The registry is passed in rather than reached
// for, so what this asserts about /metrics is about the set a service declared — and
// a test's own metrics never leak into another service's endpoint.
//
// The port is probed rather than guessed: a test that picks a fixed port fails on a
// machine that happens to be using it, which reads like a broken build.
func serving(t *testing.T, gatherer prometheus.Gatherer) string {
	t.Helper()

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := probe.Addr().String()
	require.NoError(t, probe.Close())
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)

	s := New(host, port, gatherer)
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() { errs <- s.Serve(ctx, time.Second) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-errs, "the listener closes cleanly on cancellation")
	})

	require.Eventually(t, func() bool {
		status, _, err := tryGet("http://" + addr + "/healthz")
		return err == nil && status == http.StatusOK
	}, 2*time.Second, 5*time.Millisecond, "the listener did not come up")

	return addr
}

// declaredRegistry is a service's own metrics: a counter and a gauge, named the way
// the family names everything. A vector with no children yet gathers as nothing, so
// each one is seeded rather than left empty.
func declaredRegistry(t *testing.T) *prometheus.Registry {
	t.Helper()

	reg := metrics.NewRegistry()
	refusals := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: metrics.Name("trading", "commands_refused_total"),
		Help: "commands answered with a rejection, by code.",
	}, []string{"code"})
	lag := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: metrics.Name("trading", "consumer_lag"),
		Help: "records behind the consumer's committed offset, by topic.",
	}, []string{"topic"})
	require.NoError(t, reg.Register(refusals))
	require.NoError(t, reg.Register(lag))

	refusals.WithLabelValues("NO_QUOTE").Inc()
	lag.WithLabelValues("fx.quotes").Set(0)
	return reg
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, resp.Body.Close())
	}()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

func tryGet(url string) (int, string, error) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, "", err
	}
	return resp.StatusCode, string(body), nil
}

// Liveness answers whenever the process is running, with no readiness fields: the
// things a readiness endpoint would report are startup requirements here
// (fxts_common/docs/adr/0006), and stale quotes or unpriced accounts are the market's
// state, not the process's health.
func TestHealthzIsAlwaysOK(t *testing.T) {
	addr := serving(t, declaredRegistry(t))

	status, body := get(t, "http://"+addr+"/healthz")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "ok\n", body, "a body someone might depend on is a contract nobody intended")

	// Ready is what a service would report, and liveness reports it even when the
	// service has not said it is ready: a restart cannot fix a missing topic.
	t.Cleanup(func() { SetReady(false) })
	require.Equal(t, http.StatusOK, mustGet(t, "http://"+addr+"/healthz"),
		"/healthz does not read the readiness flag")
}

func mustGet(t *testing.T, url string) int {
	t.Helper()
	status, _, err := tryGet(url)
	require.NoError(t, err)
	return status
}

// Readiness is the service's own statement, and it starts unset on purpose: a process
// that never said it was ready is not ready, and reporting otherwise would make
// /readyz the endpoint that hides a half-started service.
func TestReadyzFollowsSetReady(t *testing.T) {
	t.Cleanup(func() { SetReady(false) })
	SetReady(false)

	addr := serving(t, declaredRegistry(t))

	status, body := get(t, "http://"+addr+"/readyz")
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.Equal(t, "not ready\n", body,
		"a process that has not said it is ready is not ready")

	SetReady(true)
	require.True(t, Ready())

	status, body = get(t, "http://"+addr+"/readyz")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "ready\n", body)

	// Losing something it needs is how a running service stops being worth sending
	// work to, and /healthz keeps answering so the process is not restarted for it.
	SetReady(false)
	require.Equal(t, http.StatusServiceUnavailable, mustGet(t, "http://"+addr+"/readyz"))
	require.Equal(t, http.StatusOK, mustGet(t, "http://"+addr+"/healthz"))
}

// Everything an operator asks when the service is doing something unexpected is on
// this one port, including pprof: a loop that stalls is worth profiling on a live
// process rather than reconstructing from a log line.
func TestMetricsAndPprofAreOnTheSamePort(t *testing.T) {
	addr := serving(t, declaredRegistry(t))

	status, body := get(t, "http://"+addr+"/metrics")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, "fxts_trading_commands_refused_total")
	require.Contains(t, body, "fxts_trading_consumer_lag")

	status, body = get(t, "http://"+addr+"/debug/pprof/goroutine?debug=1")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, "goroutine profile: total",
		"the first thing to read when a loop stops moving")
}

// A service whose operational surface has no metrics still answers liveness: a
// gateway gains /healthz and pprof before it has any numbers of its own.
func TestServerWithoutAGathererStillServesLiveness(t *testing.T) {
	addr := serving(t, nil)

	status, body := get(t, "http://"+addr+"/healthz")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "ok\n", body)

	status, _ = get(t, "http://"+addr+"/metrics")
	require.Equal(t, http.StatusNotFound, status,
		"a service with no metrics answers nothing rather than Prometheus' default registry")
}

// A port collision is reported at startup, by the code that can exit, rather than by
// a goroutine nobody watches.
func TestServeReportsAPortCollision(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, busy.Close()) }()

	host, port, err := net.SplitHostPort(busy.Addr().String())
	require.NoError(t, err)

	require.Error(t, New(host, port, nil).Serve(context.Background(), time.Second))
}

// No metric carries an account or symbol label: the book is bounded by nothing, and a
// label per account would make /metrics the expensive thing about the service.
func TestDeclaredMetricNamesArePrefixedAndUnlabelledByAccount(t *testing.T) {
	families, err := declaredRegistry(t).Gather()
	require.NoError(t, err)
	require.NotEmpty(t, families)

	for _, f := range families {
		require.True(t, strings.HasPrefix(f.GetName(), metrics.Namespace+"_"),
			"a metric from this family carries the family's prefix, got %q", f.GetName())
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				require.NotContains(t, []string{"account_id", "order_id", "symbol"}, l.GetName(),
					"a high-cardinality label makes /metrics the thing that slows the service down")
			}
		}
	}

	// The labels that do exist are the ones that answer a question an operator can
	// act on: which code a service answered with, and which topic is lagging.
	labels := map[string][]string{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			var names []string
			for _, l := range m.GetLabel() {
				names = append(names, l.GetName())
			}
			labels[f.GetName()] = names
		}
	}
	require.Equal(t, []string{"code"}, labels[metrics.Name("trading", "commands_refused_total")])
	require.Equal(t, []string{"topic"}, labels[metrics.Name("trading", "consumer_lag")])
}

// Gauges that nobody sets are indistinguishable from zero, so anything with no worker
// to report it — pool state, cache sizes, consumer lag — needs a ticker of its own,
// and that ticker has to stop when the process stops.
func TestObserveTicksUntilCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := make(chan int, 1)
	count := 0

	done := make(chan struct{})
	go func() {
		defer close(done)
		Observe(ctx, 10*time.Millisecond, func() {
			count++
			calls <- count
		})
	}()

	require.GreaterOrEqual(t, <-calls, 1)
	require.GreaterOrEqual(t, <-calls, 2, "it repeats rather than reporting once")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Observe kept ticking after its context was cancelled")
	}
}
