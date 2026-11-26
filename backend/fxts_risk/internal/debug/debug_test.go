package debug

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"fxts_risk/internal/model"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// serving starts the real server on a port nobody else holds and returns its
// address. The port is probed rather than guessed: a test that picks a fixed port
// fails on a machine that happens to be using it, which reads like a broken build.
func serving(t *testing.T) string {
	t.Helper()

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := probe.Addr().String()
	require.NoError(t, probe.Close())
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)

	s := New(host, port)
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() { errs <- s.Serve(ctx, time.Second) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-errs, "the listener closes cleanly on cancellation")
	})
	return addr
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

// Liveness answers whenever the process is running, with no readiness fields: the
// things a readiness endpoint would report are startup requirements here
// (docs/adr/0005), and stale quotes or Unpriced accounts are the market's state,
// not this process's health.
func TestHealthzIsAlwaysOK(t *testing.T) {
	addr := serving(t)

	// The listener is up a moment after Serve is called, so wait for the first
	// successful answer rather than assuming the port is ready.
	require.Eventually(t, func() bool {
		status, _, err := tryGet("http://" + addr + "/healthz")
		return err == nil && status == http.StatusOK
	}, 2*time.Second, 5*time.Millisecond)

	status, body := get(t, "http://"+addr+"/healthz")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "ok\n", body, "a body someone might depend on is a contract nobody intended")

	resp, err := http.Post("http://"+addr+"/healthz", "", nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode,
		"it is a liveness check, not a command")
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

// Everything an operator asks when the service is doing something unexpected is on
// this one port, including pprof: an evaluation loop that stalls is worth profiling
// on a live process rather than reconstructing from a log line.
func TestMetricsAndPprofAreOnTheSamePort(t *testing.T) {
	addr := serving(t)

	require.Eventually(t, func() bool {
		status, _, err := tryGet("http://" + addr + "/healthz")
		return err == nil && status == http.StatusOK
	}, 2*time.Second, 5*time.Millisecond)

	status, body := get(t, "http://"+addr+"/metrics")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, "fxts_risk_quote_symbols")
	require.Contains(t, body, "fxts_risk_close_published_total")
	require.Contains(t, body, "fxts_risk_close_pending")
	require.Contains(t, body, "fxts_risk_evaluate_duration_seconds")

	status, body = get(t, "http://"+addr+"/debug/pprof/goroutine?debug=1")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, "goroutine profile: total",
		"the first thing to read when a loop stops moving")
}

// A port collision is reported at startup, by the code that can exit, rather than
// by a goroutine nobody watches.
func TestServeReportsAPortCollision(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, busy.Close()) }()

	host, port, err := net.SplitHostPort(busy.Addr().String())
	require.NoError(t, err)

	require.Error(t, New(host, port).Serve(context.Background(), time.Second))
}

// No metric carries an account or symbol label: the book is bounded by nothing, and
// a label per account would make /metrics the expensive thing about this service.
func TestMetricNamesArePrefixedAndUnlabelledByAccount(t *testing.T) {
	// A vector with no children yet gathers as nothing, so seed one of each rather
	// than depending on another test having observed something.
	ObserveRefusal(model.CodeValidation)
	ConsumerLag.WithLabelValues("fx.trades").Set(0)

	families, err := Registry.Gather()
	require.NoError(t, err)
	require.NotEmpty(t, families)

	for _, f := range families {
		require.True(t, strings.HasPrefix(f.GetName(), "fxts_risk_"),
			"a metric from this process carries this process's prefix, got %q", f.GetName())
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				require.NotContains(t, []string{"account_id", "order_id", "symbol"}, l.GetName(),
					"a high-cardinality label makes /metrics the thing that slows the service down")
			}
		}
	}

	// The two labels that do exist are the two that answer a question an operator
	// can act on: which code trading answered with, and which topic is lagging.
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
	require.Equal(t, []string{"code"}, labels["fxts_risk_close_refusals_total"])
	require.Equal(t, []string{"topic"}, labels["fxts_risk_consumer_lag"])
}

// A refusal is counted under the code trading gave, and a clock disagreement is
// counted separately: a process running ahead of trading has every close refused
// FUTURE_TIMESTAMP while nothing else here looks broken.
func TestObserveRefusalCountsTheCodeAndAClockFaultSeparately(t *testing.T) {
	before := testutil.ToFloat64(CloseRefusals.WithLabelValues(string(model.CodeQuoteStale)))
	clock := testutil.ToFloat64(CloseClockFaults)

	ObserveRefusal(model.CodeQuoteStale)
	require.Equal(t, before+1, testutil.ToFloat64(CloseRefusals.WithLabelValues(string(model.CodeQuoteStale))))
	require.Equal(t, clock, testutil.ToFloat64(CloseClockFaults), "a stale market price is not a clock fault")

	for _, code := range []model.Code{model.CodeFutureTimestamp, model.CodeStaleCommand} {
		ObserveRefusal(code)
	}
	require.Equal(t, clock+2, testutil.ToFloat64(CloseClockFaults))
	require.Equal(t, before+1, testutil.ToFloat64(CloseRefusals.WithLabelValues(string(model.CodeQuoteStale))))
}

// Gauges that nobody sets are indistinguishable from zero, so anything with no
// worker to report it — pool state, cache sizes, consumer lag — needs a ticker of
// its own, and that ticker has to stop when the process stops.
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
