package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// One namespace for the family is what lets a dashboard or an alert select the whole
// system; the service inside the name is what stops two services publishing the same
// gauge about different things.
func TestNameIsTheFamiliesOwnSpelling(t *testing.T) {
	require.Equal(t, "fxts", Namespace)

	require.Equal(t, "fxts_trading_commands_executed_total", Name("trading", "commands_executed_total"))
	require.Equal(t, "fxts_risk_orders_closed_total", Name("risk", "orders_closed_total"))
	require.Equal(t, "fxts_gateway_quotes_received_total", Name("gateway", "quotes_received_total"))

	require.Equal(t, "fxts_trading_consumer_lag", Name("trading", "consumer_lag"),
		"a gauge that is a count carries no unit")
	require.Equal(t, "fxts_trading_command_seconds", Name("trading", "command_seconds"),
		"and a duration is spelled in base units")

	// Two services never publish the same name about different things, which is what
	// the service part of the name is for.
	require.NotEqual(t, Name("trading", "consumer_lag"), Name("risk", "consumer_lag"))

	// The name is not built from labels, so a scrape of one instance cannot answer for
	// another instance that is not running.
	require.Equal(t, "fxts_trading_consumer_lag", Name("trading", "consumer_lag"))
}

// A name typed by hand in three services is a name three services can spell
// differently, so the composition is the only place the shape exists.
func TestNameComposesIntoANamePrometheusAccepts(t *testing.T) {
	reg := NewRegistry()

	counter := prometheus.NewCounter(prometheus.CounterOpts{
		Name: Name("trading", "commands_executed_total"),
		Help: "commands the engine finished.",
	})
	reg.MustRegister(counter)
	counter.Add(3)

	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.Equal(t, "fxts_trading_commands_executed_total", families[0].GetName())
	require.Equal(t, "COUNTER", families[0].GetType().String(), "a _total name is a counter")
	require.Equal(t, float64(3), families[0].GetMetric()[0].GetCounter().GetValue())
}

// Each service declares its numbers in a registry of its own, so what /metrics
// publishes is exactly what that service declared rather than everything any library
// registered globally.
func TestNewRegistryIsTheServicesOwn(t *testing.T) {
	first := NewRegistry()
	second := NewRegistry()
	require.NotSame(t, first, second, "two registries are two services' numbers")

	first.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{
		Name: Name("gateway", "trade_streams_open"),
		Help: "trade streams this instance is holding.",
	}))

	inFirst, err := first.Gather()
	require.NoError(t, err)
	require.Len(t, inFirst, 1, "the gauge is in the registry it was declared in")

	inSecond, err := second.Gather()
	require.NoError(t, err)
	require.Empty(t, inSecond, "and not in another service's")

	// A fresh registry is empty, which is what a test that asserts a metric moved needs
	// to be able to build.
	require.Empty(t, mustGather(t, NewRegistry()))
}

// A name built by Name is a name that can be registered twice in the same registry
// without colliding with another service's metric of the same shape.
func TestTwoServicesDoNotCollideInOneRegistry(t *testing.T) {
	reg := NewRegistry()

	trading := prometheus.NewGauge(prometheus.GaugeOpts{Name: Name("trading", "consumer_lag"), Help: "fx.orders."})
	risk := prometheus.NewGauge(prometheus.GaugeOpts{Name: Name("risk", "consumer_lag"), Help: "fx.accounts."})
	require.NoError(t, reg.Register(trading))
	require.NoError(t, reg.Register(risk), "the service part of the name is what keeps them apart")

	trading.Set(7)
	risk.Set(2)

	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 2)
	by := map[string]float64{}
	for _, f := range families {
		by[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
	}
	require.Equal(t, map[string]float64{
		"fxts_trading_consumer_lag": 7,
		"fxts_risk_consumer_lag":    2,
	}, by)
}

// A duplicate name is a registration error, which is the only way a misspelled metric
// shows up before a deploy rather than as a missing series.
func TestRegisteringTheSameNameTwiceIsAnError(t *testing.T) {
	reg := NewRegistry()
	first := prometheus.NewCounter(prometheus.CounterOpts{Name: Name("risk", "stop_outs_total"), Help: "once."})
	second := prometheus.NewCounter(prometheus.CounterOpts{Name: Name("risk", "stop_outs_total"), Help: "twice."})
	require.NoError(t, reg.Register(first))
	require.Error(t, reg.Register(second))
}

func mustGather(t *testing.T, reg *prometheus.Registry) []string {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	names := make([]string, 0, len(families))
	for _, f := range families {
		names = append(names, f.GetName())
	}
	return names
}
