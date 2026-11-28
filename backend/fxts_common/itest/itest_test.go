package itest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The whole point of the gate is that an ordinary `go test ./...` never reaches for a
// broker. A skip is not a failure, and the test body after Require never runs — which
// a subtest can observe, because t.Skip ends it.
func TestRequireSkipsWithoutTheGate(t *testing.T) {
	t.Setenv("INTEGRATION", "")
	require.False(t, Enabled(), "an unset gate means no infrastructure is expected")

	for _, helper := range []struct {
		name string
		call func(t *testing.T)
	}{
		{"Require", func(t *testing.T) { Require(t) }},
		{"Brokers", func(t *testing.T) { Brokers(t) }},
		{"Pulsar", func(t *testing.T) { _, _ = Pulsar(t) }},
		{"Topic", func(t *testing.T) { Topic(t, "ORDERS_TOPIC", "fx.orders") }},
		{"Deadline", func(t *testing.T) { _, cancel := Deadline(t, time.Second); cancel() }},
		{"Poll", func(t *testing.T) { _, cancel, _ := Poll(t, time.Second); cancel() }},
	} {
		ran := false
		ok := t.Run(helper.name, func(t *testing.T) {
			helper.call(t)
			ran = true
		})
		require.True(t, ok, "%s skips rather than failing when INTEGRATION is unset", helper.name)
		require.False(t, ran, "%s never reaches the code past the gate", helper.name)
	}
}

func TestRequireRunsWhenGated(t *testing.T) {
	t.Setenv("INTEGRATION", "1")
	require.True(t, Enabled())
	Require(t) // no skip, no failure: this test is the proof
}

// "0" and "" are not a gate. A run that set INTEGRATION=true by hand should still be a
// run against infrastructure, but the contract this package states is INTEGRATION=1,
// so anything else stays a skip rather than silently becoming an integration run.
func TestEnabledIsExactlyOne(t *testing.T) {
	for _, v := range []string{"true", "yes", "2", " 1 ", ""} {
		t.Setenv("INTEGRATION", v)
		require.False(t, Enabled(), "%q", v)
	}
	t.Setenv("INTEGRATION", "1")
	require.True(t, Enabled())
}

// The defaults are the ports fxts_trading's compose publishes, so a gated run after
// `podman compose up` needs no environment at all. They are duplicated here because a
// default that drifts from compose is a test that connects to nothing.
func TestEndpointsDefaultToTheComposePorts(t *testing.T) {
	for _, name := range []string{"INTEGRATION", "KAFKA_BROKERS", "PULSAR_URL", "PULSAR_ADMIN_URL", "ORDERS_TOPIC"} {
		t.Setenv(name, "")
	}
	t.Setenv("INTEGRATION", "1")

	require.Equal(t, []string{DefaultKafkaBrokers}, Brokers(t))
	url, admin := Pulsar(t)
	require.Equal(t, DefaultPulsarURL, url)
	require.Equal(t, DefaultPulsarAdmin, admin)
	require.Equal(t, "fx.orders", Topic(t, "ORDERS_TOPIC", "fx.orders"),
		"an unset topic name is the contract's own name, not a test-only one")
}

func TestEndpointsComeFromTheEnvironment(t *testing.T) {
	t.Setenv("INTEGRATION", "1")
	t.Setenv("KAFKA_BROKERS", " kafka-1:9092 , kafka-2:9093 ")
	t.Setenv("PULSAR_URL", "pulsar://elsewhere:6650")
	t.Setenv("PULSAR_ADMIN_URL", "http://elsewhere:8080")
	t.Setenv("ORDERS_TOPIC", "fx.orders.staging")

	require.Equal(t, []string{"kafka-1:9092", "kafka-2:9093"}, Brokers(t),
		"a bootstrap list is split and trimmed the way config reads one")
	url, admin := Pulsar(t)
	require.Equal(t, "pulsar://elsewhere:6650", url)
	require.Equal(t, "http://elsewhere:8080", admin)
	require.Equal(t, "fx.orders.staging", Topic(t, "ORDERS_TOPIC", "fx.orders"))
}

// A name nobody else is using is what keeps a second run from inheriting the first
// run's committed offsets, which reads as a consumer that received nothing.
func TestNameIsPrefixedAndNeverRepeats(t *testing.T) {
	first := Name("group")
	second := Name("group")

	require.True(t, strings.HasPrefix(first, "group-"), "%s", first)
	require.NotEqual(t, first, second)
	require.NotEqual(t, "group", Name("group"), "a prefix alone is the same group every run")
}

// The budget bounds a test's broker round trips, and the context is cancelled when it
// expires rather than when the test ends: a receive loop that never returns would
// otherwise hold the process past the test's own timeout.
func TestDeadlineExpiresOnItsBudget(t *testing.T) {
	t.Setenv("INTEGRATION", "1")

	ctx, cancel := Deadline(t, 30*time.Millisecond)
	select {
	case <-ctx.Done():
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("the deadline never expired")
	}
	cancel() // idempotent, and t.Cleanup calls it too
}

func TestPollReportsWhenItStopsWaiting(t *testing.T) {
	t.Setenv("INTEGRATION", "1")

	budget := 200 * time.Millisecond
	before := time.Now()
	ctx, cancel, until := Poll(t, budget)
	defer cancel()

	require.NoError(t, ctx.Err(), "a receive loop starts with time left to poll")
	require.True(t, until.After(before), "the deadline is in the future")
	require.WithinDuration(t, before.Add(budget), until, budget)
}
