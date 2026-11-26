package config

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The optional names are cleared rather than left alone, so a test reads this
// service's defaults instead of whatever the developer's shell happens to export.
var optional = []string{
	"STOPOUT_LEVEL", "SYNC_INTERVAL", "QUOTE_MAX_AGE", "QUOTE_QUEUE_MAX",
	"CLOSE_MAX_ATTEMPTS", "CLOSE_PENDING_TTL", "DB_MAX_CONNS",
	"TOPIC_ORDERS", "TOPIC_QUOTES", "TOPIC_TRADES", "GROUP_TRADES", "GROUP_QUOTES",
	"INSTANCE_ID", "HOST", "PORT",
}

// requiredEnv sets the three values that have no fallback: a risk engine that
// guesses where its prices and its balances come from looks healthy while deciding
// nothing at all.
func requiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("TRADING_DATABASE_URL", "postgres://fxts_risk@127.0.0.1:5433/fxts_trading")
	for _, name := range optional {
		t.Setenv(name, "")
	}
}

func TestLoadDefaults(t *testing.T) {
	requiredEnv(t)
	require.NoError(t, Load())

	require.Equal(t, BrokerKafka, BrokerKind)
	require.Equal(t, []string{"127.0.0.1:9092"}, KafkaBrokers)
	require.Equal(t, "fx.orders", TopicOrders)
	require.Equal(t, "fx.quotes", TopicQuotes)
	require.Equal(t, "fx.trades", TopicTrades)
	require.Equal(t, "fxts-risk-trades", GroupTrades)

	// One threshold, and no margin-call warning: see GLOSSARY.md.
	require.Equal(t, "0.5", StopoutLevel.String())
	require.Equal(t, 60*time.Second, SyncInterval)
	require.Equal(t, time.Second, QuoteMaxAge)
	require.Equal(t, 512, QuoteQueueMax)
	require.Equal(t, 3, CloseMaxAttempts)
	require.Equal(t, 30*time.Second, ClosePendingTTL)
	require.Equal(t, 8, MaxConns)
	require.Equal(t, "0.0.0.0", Host)
	require.Equal(t, "8082", Port, "8081 is trading's operational port, so this service does not collide with it")
}

// fx.quotes is broadcast: each instance needs its own group, or a shared group
// would hand each instance a sixth of the prices and the book would be priced from
// whatever arrived. fx.trades is the opposite — partition ownership splits it.
func TestGroupQuotesIsPerInstanceAndGroupTradesIsShared(t *testing.T) {
	requiredEnv(t)
	t.Setenv("INSTANCE_ID", "risk-a")
	require.NoError(t, Load())

	require.Equal(t, "fxts-risk-quotes-risk-a", GroupQuotes)
	require.Equal(t, "fxts-risk-trades", GroupTrades)
	require.Equal(t, "risk-a", InstanceID)

	t.Setenv("GROUP_QUOTES", "explicit-group")
	require.NoError(t, Load())
	require.Equal(t, "explicit-group", GroupQuotes, "an explicit group is an escape hatch, not a coincidence")
}

// The instance id is what makes the quote group stable across restarts. A hostname
// is enough because exactly one instance is meant to run; see docs/adr/0004.
func TestInstanceIDFallsBackToTheHostname(t *testing.T) {
	requiredEnv(t)
	require.NoError(t, Load())

	host, err := os.Hostname()
	require.NoError(t, err)
	require.Equal(t, "fxts-risk-quotes-"+host, GroupQuotes)
}

func TestMQKindIsCaseInsensitiveAndTheOnlyKind(t *testing.T) {
	requiredEnv(t)
	t.Setenv("MQ_KIND", "KAFKA")
	require.NoError(t, Load())
	require.Equal(t, BrokerKafka, BrokerKind)

	// A Pulsar adapter is not compiled in here; see docs/adr/0003.
	t.Setenv("MQ_KIND", "pulsar")
	require.Error(t, Load())

	t.Setenv("MQ_KIND", "")
	require.ErrorContains(t, Load(), "MQ_KIND")
}

func TestLoadRefusesAMissingBrokerOrDatabase(t *testing.T) {
	requiredEnv(t)
	t.Setenv("KAFKA_BROKERS", "")
	require.ErrorContains(t, Load(), "KAFKA_BROKERS")

	requiredEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "")
	require.ErrorContains(t, Load(), "TRADING_DATABASE_URL")

	// An empty entry is a typo in a comma-separated list, and quietly skipping it
	// would leave a broker list that looks complete.
	requiredEnv(t)
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092,,127.0.0.1:9093")
	require.ErrorContains(t, Load(), "empty entry")

	requiredEnv(t)
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092, 127.0.0.1:9093")
	require.NoError(t, Load())
	require.Equal(t, []string{"127.0.0.1:9092", "127.0.0.1:9093"}, KafkaBrokers)
}

// A typo in a number or a duration is fatal rather than defaulted. A silent
// STOPOUT_LEVEL=10 would stop out the whole book on the first tick, and a silently
// ignored SYNC_INTERVAL is how a reconcile ends up never firing.
func TestLoadRefusesATypoInAnyKnob(t *testing.T) {
	for _, tc := range []struct{ name, key, value string }{
		{"stop-out level, not a number", "STOPOUT_LEVEL", "half"},
		{"stop-out level, not a decimal", "STOPOUT_LEVEL", "1.2.3"},
		{"stop-out level of zero", "STOPOUT_LEVEL", "0"},
		{"negative stop-out level", "STOPOUT_LEVEL", "-0.5"},
		{"stop-out level above one", "STOPOUT_LEVEL", "1.01"},
		{"sync interval without a unit", "SYNC_INTERVAL", "60"},
		{"negative sync interval", "SYNC_INTERVAL", "-60s"},
		{"negative quote age", "QUOTE_MAX_AGE", "-1s"},
		{"zero quote queue", "QUOTE_QUEUE_MAX", "0"},
		{"zero attempts", "CLOSE_MAX_ATTEMPTS", "0"},
		{"zero pending ttl", "CLOSE_PENDING_TTL", "0s"},
		{"pending ttl without a unit", "CLOSE_PENDING_TTL", "30"},
		{"zero pool", "DB_MAX_CONNS", "0"},
		{"pool size, not a number", "DB_MAX_CONNS", "eight"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requiredEnv(t)
			t.Setenv(tc.key, tc.value)
			require.Error(t, Load())
		})
	}
}

// The level is a ratio, not money, and it is read as a decimal: the comparison
// that decides a liquidation must not depend on binary rounding. A quoted value is
// accepted because an env file quoting a value is normal.
func TestStopoutLevelIsReadAsADecimal(t *testing.T) {
	requiredEnv(t)
	t.Setenv("STOPOUT_LEVEL", `"0.55"`)
	require.NoError(t, Load())
	require.Equal(t, "0.55", StopoutLevel.String())

	requiredEnv(t)
	t.Setenv("STOPOUT_LEVEL", "0.4999999999")
	require.NoError(t, Load())
	require.Equal(t, "0.4999999999", StopoutLevel.String())

	// A level of 1 means every account with Equity at or below its margin is
	// closed, which is a legitimate test configuration rather than a mistake.
	requiredEnv(t)
	t.Setenv("STOPOUT_LEVEL", "1")
	require.NoError(t, Load())
	require.Equal(t, "1", StopoutLevel.String())
}

// Durations are Go durations, so a millisecond-scale test knob is writable, and
// zero is meaningful rather than an error: SYNC_INTERVAL is checked for positivity
// while QUOTE_MAX_AGE may legitimately be zero for a test that wants every held
// quote to be stale.
func TestDurationsAndZero(t *testing.T) {
	requiredEnv(t)
	t.Setenv("SYNC_INTERVAL", "250ms")
	t.Setenv("QUOTE_MAX_AGE", "0s")
	require.NoError(t, Load())
	require.Equal(t, 250*time.Millisecond, SyncInterval)
	require.Zero(t, QuoteMaxAge)

	requiredEnv(t)
	t.Setenv("SYNC_INTERVAL", "0s")
	require.ErrorContains(t, Load(), "SYNC_INTERVAL")
}
