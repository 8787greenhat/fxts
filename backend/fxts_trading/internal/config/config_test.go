package config

import (
	"testing"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/config"
	"github.com/stretchr/testify/require"
)

// baseEnv leaves the process with exactly what Load refuses to guess, so every
// test starts from a running configuration and changes only what it is about.
// An empty value counts as unset everywhere, including in the shared module.
func baseEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"MQ_KIND", "KAFKA_BROKERS", "PULSAR_URL", "PULSAR_ADMIN_URL", "DATABASE_URL",
		"DB_MAX_CONNS", "BATCH_MAX_MSGS", "BATCH_MAX_AGE", "QUEUE_MAX_MSGS",
		"QUOTE_QUEUE_MAX", "QUOTE_MAX_AGE", "CMD_MAX_AGE", "CMD_MAX_SKEW",
		"TX_TIMEOUT", "RETRY_ATTEMPTS", "INSTANCE_ID", "TOPIC_ORDERS", "TOPIC_ACCOUNTS",
		"TOPIC_QUOTES", "TOPIC_TRADES", "GROUP_ORDERS", "GROUP_ACCOUNTS", "GROUP_QUOTES",
		"HOST", "DEBUG_PORT",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("DATABASE_URL", "postgres://trading:***@127.0.0.1:5433/fxts_trading")
	t.Setenv("INSTANCE_ID", "trading-2")
}

func TestLoadRequiresWhatItCannotGuess(t *testing.T) {
	// A DEBUG_PORT that is not a number is not in this list: the operational server
	// reports it when it listens, and its log line states the address it bound. A
	// value that is not a port at all fails the listen, and a service name such as
	// "http" binds the port that name means — visible either way, so checking the
	// same setting twice would only create a second place to be wrong about it.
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
		// Pulsar without its admin endpoint cannot answer whether fx.quotes exists,
		// which is the question the startup gate has to ask (fxts_common/docs/adr/0009).
		{"pulsar without an admin url", map[string]string{
			"MQ_KIND": "pulsar", "KAFKA_BROKERS": "", "PULSAR_URL": "pulsar://127.0.0.1:6650",
		}, "PULSAR_ADMIN_URL is not set"},
		{"no database", map[string]string{"DATABASE_URL": ""}, "DATABASE_URL is not set"},
		{"a broker list with a gap", map[string]string{"KAFKA_BROKERS": "a,,b"}, "has an empty entry"},
		{"a zero connection limit", map[string]string{"DB_MAX_CONNS": "0"}, "DB_MAX_CONNS must be a positive integer"},
		{"a connection limit that is not a number", map[string]string{"DB_MAX_CONNS": "many"}, "DB_MAX_CONNS"},
		{"a flush window with no unit", map[string]string{"BATCH_MAX_AGE": "5"}, "BATCH_MAX_AGE must be a duration such as 5ms"},
		{"a negative flush window", map[string]string{"BATCH_MAX_AGE": "-5ms"}, "BATCH_MAX_AGE must be a duration of zero or more"},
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

	require.Equal(t, "trading", Platform.Service, "the name main passes, not one from the environment")
	require.Equal(t, config.BrokerKafka, Platform.BrokerKind)
	require.Equal(t, []string{"127.0.0.1:9092"}, Platform.KafkaBrokers)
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
	require.Equal(t, "0.0.0.0", Platform.Host)
	require.Equal(t, "0.0.0.0:8081", Platform.DebugAddr(),
		"the operational port this service had before, now named DEBUG_PORT")
}

func TestLoadOverrides(t *testing.T) {
	baseEnv(t)
	t.Setenv("MQ_KIND", "Pulsar") // the kind is case-insensitive on purpose
	t.Setenv("PULSAR_URL", "pulsar://127.0.0.1:6650")
	t.Setenv("PULSAR_ADMIN_URL", "http://127.0.0.1:8082")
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
	t.Setenv("TOPIC_ORDERS", "stage.orders")
	t.Setenv("GROUP_ORDERS", "stage-orders")
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("DEBUG_PORT", "9090")

	require.NoError(t, Load())

	require.Equal(t, config.BrokerPulsar, Platform.BrokerKind)
	require.True(t, Platform.IsPulsar())
	require.Equal(t, "pulsar://127.0.0.1:6650", Platform.PulsarURL)
	require.Equal(t, "http://127.0.0.1:8082", Platform.PulsarAdminURL)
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
	require.Equal(t, "stage.orders", TopicOrders)
	require.Equal(t, "stage-orders", GroupOrders)
	require.Equal(t, "127.0.0.1:9090", Platform.DebugAddr())
}

// A loadgen writes to the database and touches no broker, so an environment with no
// MQ_KIND at all must be enough to run it.
func TestLoadWithoutMQNeedsNoBroker(t *testing.T) {
	baseEnv(t)
	t.Setenv("MQ_KIND", "")
	require.NoError(t, LoadWithoutMQ())
	require.False(t, Platform.HasMQ())
	require.Equal(t, "postgres://trading:***@127.0.0.1:5433/fxts_trading", DatabaseURL)
}

// A MQ_KIND that is present and wrong is a mistake whoever reads it will act on, even
// in a process that could not have used it: loadgen refuses one rather than ignoring
// an environment it cannot honour (fxts_common/docs/adr/0002).
func TestLoadWithoutMQStillRefusesAMistypedKind(t *testing.T) {
	baseEnv(t)
	t.Setenv("MQ_KIND", "nats")
	require.ErrorContains(t, LoadWithoutMQ(), "MQ_KIND must be")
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

	require.Equal(t, []string{"127.0.0.1:9092", "127.0.0.1:9093", "127.0.0.1:9094"}, Platform.KafkaBrokers)
}
