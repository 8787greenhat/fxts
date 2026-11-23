package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// baseEnv leaves the process with exactly what Load refuses to guess, so every
// test starts from a running configuration and changes only what it is about.
// An empty value counts as unset everywhere in this package.
func baseEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"MQ_KIND", "KAFKA_BROKERS", "PULSAR_URL", "DATABASE_URL", "DB_MAX_CONNS",
		"BATCH_MAX_MSGS", "BATCH_MAX_AGE", "QUEUE_MAX_MSGS", "QUOTE_QUEUE_MAX",
		"QUOTE_MAX_AGE", "CMD_MAX_AGE", "CMD_MAX_SKEW", "TX_TIMEOUT", "RETRY_ATTEMPTS",
		"ACCOUNTS_MAX", "INSTANCE_ID", "TOPIC_ORDERS", "TOPIC_ACCOUNTS", "TOPIC_QUOTES",
		"TOPIC_TRADES", "GROUP_ORDERS", "GROUP_ACCOUNTS", "GROUP_QUOTES", "HOST", "PORT",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("DATABASE_URL", "postgres://trading:***@127.0.0.1:5433/fxts_trading")
	t.Setenv("INSTANCE_ID", "trading-2")
}

func TestLoadRequiresWhatItCannotGuess(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  map[string]string
		want string
	}{
		{"no broker kind", map[string]string{"MQ_KIND": ""}, "MQ_KIND is not set"},
		{"a broker we do not have", map[string]string{"MQ_KIND": "nats"}, "MQ_KIND must be"},
		{"kafka without brokers", map[string]string{"KAFKA_BROKERS": ""}, "KAFKA_BROKERS is not set"},
		{"pulsar without a url", map[string]string{
			"MQ_KIND": "pulsar", "KAFKA_BROKERS": "", "PULSAR_URL": "",
		}, "PULSAR_URL is not set"},
		{"no database", map[string]string{"DATABASE_URL": ""}, "DATABASE_URL is not set"},
		{"a broker list with a gap", map[string]string{"KAFKA_BROKERS": "a,,b"}, "has an empty entry"},
		{"a zero connection limit", map[string]string{"DB_MAX_CONNS": "0"}, "DB_MAX_CONNS must be a positive integer"},
		{"a connection limit that is not a number", map[string]string{"DB_MAX_CONNS": "many"}, "DB_MAX_CONNS"},
		{"a flush window with no unit", map[string]string{"BATCH_MAX_AGE": "5"}, "BATCH_MAX_AGE must be a non-negative duration"},
		{"a negative flush window", map[string]string{"BATCH_MAX_AGE": "-5ms"}, "BATCH_MAX_AGE"},
	} {
		baseEnv(t)
		for name, value := range tc.set {
			t.Setenv(name, value)
		}
		err := Load()
		require.Error(t, err, tc.name)
		require.Contains(t, err.Error(), tc.want, tc.name)
	}
}

// A defaulted setting is a setting nobody chose, so the defaults are part of the
// contract and are asserted here rather than implied by the .env.example.
func TestLoadDefaults(t *testing.T) {
	baseEnv(t)
	require.NoError(t, Load())

	require.Equal(t, BrokerKafka, BrokerKind)
	require.Equal(t, []string{"127.0.0.1:9092"}, KafkaBrokers)
	require.Equal(t, "postgres://trading:***@127.0.0.1:5433/fxts_trading", DatabaseURL)

	require.Equal(t, "fx.orders", TopicOrders)
	require.Equal(t, "fx.accounts", TopicAccount)
	require.Equal(t, "fx.quotes", TopicQuotes)
	require.Equal(t, "fx.trades", TopicTrades)

	require.Equal(t, "fxts-trading-orders", GroupOrders)
	require.Equal(t, "fxts-trading-accounts", GroupAccount)

	require.Equal(t, 16, MaxConns)
	require.Equal(t, 100, BatchMaxMsgs)
	require.Equal(t, 5*time.Millisecond, BatchMaxAge)
	require.Equal(t, 1000, QueueMaxMsgs)
	require.Equal(t, 512, QuoteQueueMax)
	require.Equal(t, time.Second, QuoteMaxAge)
	require.Equal(t, 30*time.Second, CmdMaxAge)
	require.Equal(t, 5*time.Second, CmdMaxSkew)
	require.Equal(t, 5*time.Second, TxTimeout)
	require.Equal(t, 3, RetryAttempts)
	require.Equal(t, 100_000, AccountsMax)
	require.Equal(t, "0.0.0.0", Host)
	require.Equal(t, "8081", Port)
}

func TestLoadOverrides(t *testing.T) {
	baseEnv(t)
	t.Setenv("MQ_KIND", "Pulsar") // the kind is case-insensitive on purpose
	t.Setenv("PULSAR_URL", "pulsar://127.0.0.1:6650")
	t.Setenv("DB_MAX_CONNS", "8")
	t.Setenv("BATCH_MAX_MSGS", "50")
	t.Setenv("BATCH_MAX_AGE", "10ms")
	t.Setenv("QUEUE_MAX_MSGS", "2000")
	t.Setenv("QUOTE_QUEUE_MAX", "64")
	t.Setenv("QUOTE_MAX_AGE", "250ms")
	t.Setenv("CMD_MAX_AGE", "1m")
	t.Setenv("CMD_MAX_SKEW", "0") // zero means "no skew limit"
	t.Setenv("TX_TIMEOUT", "2s")
	t.Setenv("RETRY_ATTEMPTS", "1")
	t.Setenv("ACCOUNTS_MAX", "10000")
	t.Setenv("TOPIC_ORDERS", "stage.orders")
	t.Setenv("GROUP_ORDERS", "stage-orders")
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("PORT", "9090")

	require.NoError(t, Load())

	require.Equal(t, BrokerPulsar, BrokerKind)
	require.Equal(t, "pulsar://127.0.0.1:6650", PulsarURL)
	require.Equal(t, 8, MaxConns)
	require.Equal(t, 50, BatchMaxMsgs)
	require.Equal(t, 10*time.Millisecond, BatchMaxAge)
	require.Equal(t, 2000, QueueMaxMsgs)
	require.Equal(t, 64, QuoteQueueMax)
	require.Equal(t, 250*time.Millisecond, QuoteMaxAge)
	require.Equal(t, time.Minute, CmdMaxAge)
	require.Equal(t, time.Duration(0), CmdMaxSkew)
	require.Equal(t, 2*time.Second, TxTimeout)
	require.Equal(t, 1, RetryAttempts)
	require.Equal(t, 10_000, AccountsMax)
	require.Equal(t, "stage.orders", TopicOrders)
	require.Equal(t, "stage-orders", GroupOrders)
	require.Equal(t, "127.0.0.1", Host)
	require.Equal(t, "9090", Port)
}

// Command topics are shared so one instance owns each partition; the quote topic
// is named per instance so every instance sees every price. Getting this wrong is
// silent: prices would simply stop arriving at some processes.
func TestQuoteSubscriptionIsPerInstanceAndCommandSubscriptionsAreNot(t *testing.T) {
	baseEnv(t)
	require.NoError(t, Load())

	require.Equal(t, "trading-2", InstanceID)
	require.Equal(t, "fxts-trading-quotes-trading-2", GroupQuotes)
	require.NotEqual(t, GroupQuotes, GroupOrders)
	require.NotEqual(t, GroupQuotes, GroupAccount)

	// An explicit override wins, so a deployment can name the instance itself.
	baseEnv(t)
	t.Setenv("GROUP_QUOTES", "shared-quotes")
	require.NoError(t, Load())
	require.Equal(t, "shared-quotes", GroupQuotes)
}

// Without INSTANCE_ID the hostname identifies the process, which is what a
// container's name already is.
func TestInstanceIDFallsBackToTheHostname(t *testing.T) {
	baseEnv(t)
	t.Setenv("INSTANCE_ID", "")
	require.NoError(t, Load())

	require.NotEmpty(t, InstanceID)
	require.Equal(t, "fxts-trading-quotes-"+InstanceID, GroupQuotes)
}

func TestBrokerListAcceptsSeveralEndpoints(t *testing.T) {
	baseEnv(t)
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092, 127.0.0.1:9093 ,127.0.0.1:9094")
	require.NoError(t, Load())

	require.Equal(t, []string{"127.0.0.1:9092", "127.0.0.1:9093", "127.0.0.1:9094"}, KafkaBrokers)
}
