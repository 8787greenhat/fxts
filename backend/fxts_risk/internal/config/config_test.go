package config

import (
	"os"
	"testing"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/config"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"github.com/stretchr/testify/require"
)

// baseEnv leaves the process with exactly what Load refuses to guess, so every test
// starts from a running configuration and changes only what it is about. An empty
// value counts as unset everywhere, including in the shared module.
func baseEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"MQ_KIND", "KAFKA_BROKERS", "PULSAR_URL", "PULSAR_ADMIN_URL",
		"TRADING_DATABASE_URL", "DB_MAX_CONNS",
		"STOPOUT_LEVEL", "SYNC_INTERVAL", "QUOTE_MAX_AGE", "QUOTE_QUEUE_MAX",
		"CLOSE_MAX_ATTEMPTS", "CLOSE_PENDING_TTL",
		"TOPIC_ORDERS", "TOPIC_QUOTES", "TOPIC_TRADES", "GROUP_TRADES", "GROUP_QUOTES",
		"INSTANCE_ID", "HOST", "DEBUG_PORT",
	} {
		t.Setenv(name, "")
	}
	// The three values with no fallback: a risk engine that guesses where its
	// prices and its balances come from looks healthy while deciding nothing.
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("TRADING_DATABASE_URL", "postgres://fxts_risk@127.0.0.1:5433/fxts_trading")
}

func TestLoadDefaults(t *testing.T) {
	baseEnv(t)
	require.NoError(t, Load())

	require.Equal(t, "risk", Platform.Service, "the name main passes, not one from the environment")
	require.Equal(t, config.BrokerKafka, Platform.BrokerKind)
	require.Equal(t, []string{"127.0.0.1:9092"}, Platform.KafkaBrokers)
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
	require.Equal(t, "0.0.0.0", Platform.Host)
	require.Equal(t, "8083", Platform.DebugPort,
		"8080 is the gateway's and 8081 is trading's, and 8082 is where trading's Pulsar profile maps the admin API this service has to reach")
	require.Equal(t, "0.0.0.0:8083", Platform.DebugAddr())
}

// fx.quotes is broadcast: each instance needs its own group, or a shared group
// would hand each instance a fraction of the prices and the book would be priced
// from whatever arrived. fx.trades is the opposite — partition ownership splits it.
func TestGroupQuotesIsPerInstanceAndGroupTradesIsShared(t *testing.T) {
	baseEnv(t)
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
// is enough because exactly one instance is meant to run; see docs/adr/fxts_risk/0004.
func TestInstanceIDFallsBackToTheHostname(t *testing.T) {
	baseEnv(t)
	require.NoError(t, Load())

	host, err := os.Hostname()
	require.NoError(t, err)
	require.Equal(t, host, Platform.InstanceID)
	require.Equal(t, "fxts-risk-quotes-"+host, GroupQuotes)
}

// Both adapters are compiled in and MQ_KIND picks one, as in trading. Each kind is
// asked for its own endpoints and not the other's: a Pulsar-configured process is
// not told to set KAFKA_BROKERS, and a Kafka one is not told to set PULSAR_URL.
func TestEachKindIsAskedForItsOwnEndpoints(t *testing.T) {
	pulsar := map[string]string{
		"MQ_KIND": "pulsar", "KAFKA_BROKERS": "",
		"PULSAR_URL": "pulsar://127.0.0.1:6650", "PULSAR_ADMIN_URL": "http://127.0.0.1:8082",
	}

	baseEnv(t)
	t.Setenv("KAFKA_BROKERS", "")
	require.ErrorContains(t, Load(), "KAFKA_BROKERS is not set")

	baseEnv(t)
	for name, value := range pulsar {
		t.Setenv(name, value)
	}
	require.NoError(t, Load(), "Pulsar does not need a broker list it will not use")
	require.True(t, Platform.IsPulsar())
	require.Equal(t, "pulsar://127.0.0.1:6650", Platform.PulsarURL)
	require.Equal(t, "http://127.0.0.1:8082", Platform.PulsarAdminURL)

	// The admin endpoint is not derivable from the service URL and not optional:
	// the startup gate asks whether the topics exist and the lag metric asks how
	// far behind it is, and pulsar:// answers neither (docs/adr/fxts_common/0009).
	baseEnv(t)
	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("PULSAR_URL", "pulsar://127.0.0.1:6650")
	require.ErrorContains(t, Load(), "PULSAR_ADMIN_URL is not set")

	baseEnv(t)
	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("KAFKA_BROKERS", "")
	require.ErrorContains(t, Load(), "PULSAR_URL is not set")
}

// The kind is matched case-insensitively and nothing else about it is guessed: an
// unset MQ_KIND is a deploy that left it out, not kafka.
func TestMQKindIsCaseInsensitive(t *testing.T) {
	baseEnv(t)
	t.Setenv("MQ_KIND", "KAFKA")
	require.NoError(t, Load())
	require.True(t, Platform.IsKafka())
	require.Empty(t, Platform.PulsarURL, "the transport this process is not using is not half-configured into it")

	baseEnv(t)
	t.Setenv("MQ_KIND", "redis")
	require.ErrorContains(t, Load(), `must be "kafka" or "pulsar"`)

	baseEnv(t)
	t.Setenv("MQ_KIND", "")
	require.ErrorContains(t, Load(), "MQ_KIND is not set")
}

func TestLoadRefusesAMissingBrokerOrDatabase(t *testing.T) {
	baseEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "")
	require.ErrorContains(t, Load(), "TRADING_DATABASE_URL is not set")

	// An empty entry is a typo in a comma-separated list, and quietly skipping it
	// would leave a broker list that looks complete.
	baseEnv(t)
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092,,127.0.0.1:9093")
	require.ErrorContains(t, Load(), "empty entry")

	baseEnv(t)
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092, 127.0.0.1:9093")
	require.NoError(t, Load())
	require.Equal(t, []string{"127.0.0.1:9092", "127.0.0.1:9093"}, Platform.KafkaBrokers)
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
		{"zero sync interval", "SYNC_INTERVAL", "0s"},
		{"negative quote age", "QUOTE_MAX_AGE", "-1s"},
		{"zero quote queue", "QUOTE_QUEUE_MAX", "0"},
		{"zero attempts", "CLOSE_MAX_ATTEMPTS", "0"},
		{"zero pending ttl", "CLOSE_PENDING_TTL", "0s"},
		{"pending ttl without a unit", "CLOSE_PENDING_TTL", "30"},
		{"negative pending ttl", "CLOSE_PENDING_TTL", "-5s"},
		{"zero pool", "DB_MAX_CONNS", "0"},
		{"pool size, not a number", "DB_MAX_CONNS", "eight"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseEnv(t)
			t.Setenv(tc.key, tc.value)
			require.Error(t, Load(), tc.name)
		})
	}
}

// The level is a ratio, not money, and it is read as a decimal: the comparison that
// decides a liquidation must not depend on binary rounding (docs/adr/fxts_common/0005).
func TestStopoutLevelIsReadAsADecimal(t *testing.T) {
	baseEnv(t)
	t.Setenv("STOPOUT_LEVEL", "0.55")
	require.NoError(t, Load())
	require.Equal(t, "0.55", StopoutLevel.String())

	// A value that arrives with quote characters inside it is refused rather than
	// unwrapped. A shell sourcing an env file strips the quotes itself, so the only
	// way one reaches this process is a deploy that wrote the wire's JSON spelling
	// into the environment, and the error names the variable it has to go fix.
	baseEnv(t)
	t.Setenv("STOPOUT_LEVEL", `"0.55"`)
	require.ErrorContains(t, Load(), `STOPOUT_LEVEL must be a decimal number`)

	baseEnv(t)
	t.Setenv("STOPOUT_LEVEL", "0.4999999999")
	require.NoError(t, Load())
	require.Equal(t, "0.4999999999", StopoutLevel.String())

	// A level of 1 means every account with Equity at or below its margin is
	// closed, which is a legitimate test configuration rather than a mistake.
	baseEnv(t)
	t.Setenv("STOPOUT_LEVEL", "1")
	require.NoError(t, Load())
	require.Equal(t, "1", StopoutLevel.String())
}

// Durations are Go durations, so a millisecond-scale test knob is writable, and
// QUOTE_MAX_AGE may legitimately be zero for a test that wants every held quote
// usable — SYNC_INTERVAL is checked for positivity because a reconcile that never
// fires is a view nobody reconciled.
func TestDurationsAndZero(t *testing.T) {
	baseEnv(t)
	t.Setenv("SYNC_INTERVAL", "250ms")
	t.Setenv("QUOTE_MAX_AGE", "0s")
	require.NoError(t, Load())
	require.Equal(t, 250*time.Millisecond, SyncInterval)
	require.Zero(t, QuoteMaxAge)
}

// The topic names come from the contract, so a deploy that leaves them alone gets
// the names the other two services publish to; overriding one is a cluster that
// names topics differently, and the startup gate says which name it asked about.
func TestTopicNamesComeFromTheContract(t *testing.T) {
	baseEnv(t)
	require.NoError(t, Load())
	require.Equal(t, wire.TopicOrders, TopicOrders)

	baseEnv(t)
	t.Setenv("TOPIC_QUOTES", "persistent://fx/trading/fx.quotes")
	require.NoError(t, Load())
	require.Equal(t, "persistent://fx/trading/fx.quotes", TopicQuotes)
}
