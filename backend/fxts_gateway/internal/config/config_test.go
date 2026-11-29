package config

import (
	"strings"
	"testing"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

const hexKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// baseEnv sets the values Load has no fallback for, so a test that is about some
// other variable does not have to repeat them.
func baseEnv(t *testing.T) {
	t.Helper()
	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", hexKey)
	t.Setenv("DATABASE_URL", "postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable")
	t.Setenv("TRADING_DATABASE_URL", "postgres://fxts_gateway:read@127.0.0.1:5433/fxts_trading?sslmode=disable")
}

func TestLoad(t *testing.T) {
	baseEnv(t)
	t.Setenv("JWT_REFRESH_KEY", strings.Repeat("f", 64))
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("DEBUG_PORT", "9100")
	t.Setenv("PORT", "9000")
	t.Setenv("DB_MAX_CONNS", "3")
	t.Setenv("ADMIN_USERNAME", "rootadmin")
	t.Setenv("ADMIN_PASSWORD", "admin-password-1")
	t.Setenv("TOKEN_SWEEP_INTERVAL", "30s")
	t.Setenv("TRADING_DB_MAX_CONNS", "2")
	t.Setenv("ORDER_RATE_PER_USER_PER_SEC", "2")
	t.Setenv("MQ_KIND", "KAFKA")
	t.Setenv("KAFKA_BROKERS", "localhost:9092, localhost:9093")
	t.Setenv("TOPIC_ORDERS", "custom.orders")
	t.Setenv("TOPIC_ACCOUNTS", "custom.accounts")
	t.Setenv("TOPIC_TRADES", "custom.trades")
	t.Setenv("TOPIC_QUOTES", "custom.quotes")

	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(JwtKey) != 32 || len(RefreshKey) != 32 {
		t.Errorf("key lengths = %d/%d, want 32/32", len(JwtKey), len(RefreshKey))
	}
	if DatabaseURL == "" || Port != "9000" || MaxConns != 3 {
		t.Errorf("Port=%q MaxConns=%d DatabaseURL=%q", Port, MaxConns, DatabaseURL)
	}
	// The bind address and the operational port are the platform's, so the same
	// variables mean the same thing in all three services.
	if Platform.Host != "127.0.0.1" || Platform.DebugPort != "9100" {
		t.Errorf("Platform host/port = %q:%q, want 127.0.0.1:9100", Platform.Host, Platform.DebugPort)
	}
	if AdminUsername != "rootadmin" || AdminPassword != "admin-password-1" {
		t.Errorf("admin credentials = %q/%q", AdminUsername, AdminPassword)
	}
	if TokenSweepInterval != 30*time.Second {
		t.Errorf("TokenSweepInterval = %v, want 30s", TokenSweepInterval)
	}
	if TradingDBMaxConns != 2 || OrderRatePerUserPerSec != 2 {
		t.Errorf("TradingDBMaxConns=%d OrderRate=%d", TradingDBMaxConns, OrderRatePerUserPerSec)
	}
	// MQ_KIND is matched case-insensitively, and the broker list drops the empty
	// entries a trailing comma or a space leaves behind.
	if !Platform.IsKafka() || len(Platform.KafkaBrokers) != 2 || Platform.KafkaBrokers[1] != "localhost:9093" {
		t.Errorf("kind=%q brokers=%v", Platform.BrokerKind, Platform.KafkaBrokers)
	}
	if TopicOrders != "custom.orders" || TopicAccounts != "custom.accounts" ||
		TopicTrades != "custom.trades" || TopicQuotes != "custom.quotes" {
		t.Errorf("topics = %q/%q/%q/%q", TopicOrders, TopicAccounts, TopicTrades, TopicQuotes)
	}
	if err := RequireMQ(); err != nil {
		t.Errorf("RequireMQ with a complete kafka setup = %v, want nil", err)
	}
}

func TestLoadDefaults(t *testing.T) {
	baseEnv(t)
	for _, name := range []string{
		"HOST", "DEBUG_PORT", "PORT", "DB_MAX_CONNS", "ADMIN_USERNAME", "ADMIN_PASSWORD",
		"TOKEN_SWEEP_INTERVAL", "TRADING_DB_MAX_CONNS", "ORDER_RATE_PER_USER_PER_SEC",
		"MQ_KIND", "KAFKA_BROKERS", "PULSAR_URL", "PULSAR_ADMIN_URL",
		"TOPIC_ORDERS", "TOPIC_ACCOUNTS", "TOPIC_TRADES", "TOPIC_QUOTES",
		"GROUP_TRADES", "GROUP_QUOTES", "INSTANCE_ID",
	} {
		t.Setenv(name, "")
	}

	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if Platform.Host != "0.0.0.0" || Port != "8080" || MaxConns != 10 {
		t.Errorf("defaults = %q:%q maxConns=%d, want 0.0.0.0:8080 maxConns=10",
			Platform.Host, Port, MaxConns)
	}
	// 8084 is this service's operational port, and not 8080: /metrics must not sit
	// on the port callers reach (docs/adr/fxts_gateway/0011).
	if Platform.DebugPort != "8084" {
		t.Errorf("DebugPort = %q, want 8084", Platform.DebugPort)
	}
	if AdminUsername != "" || AdminPassword != "" {
		t.Errorf("admin credentials = %q/%q, want empty", AdminUsername, AdminPassword)
	}
	if TokenSweepInterval != TokenSweepIntervalDefault {
		t.Errorf("TokenSweepInterval = %v, want %v", TokenSweepInterval, TokenSweepIntervalDefault)
	}
	if TradingDBMaxConns != TradingDBMaxConnsDefault || OrderRatePerUserPerSec != OrderRateDefault {
		t.Errorf("TradingDBMaxConns=%d OrderRate=%d, want %d/%d",
			TradingDBMaxConns, OrderRatePerUserPerSec, TradingDBMaxConnsDefault, OrderRateDefault)
	}
	// An unset MQ_KIND is a deployment that does not publish: Load accepts it, and
	// RequireMQ is what refuses.
	if Platform.HasMQ() || Platform.KafkaBrokers != nil {
		t.Errorf("MQ defaults = %q/%v, want no kind and no brokers", Platform.BrokerKind, Platform.KafkaBrokers)
	}
	if err := RequireMQ(); err == nil || !strings.Contains(err.Error(), "MQ_KIND") {
		t.Errorf("RequireMQ with no MQ_KIND = %v, want an error naming MQ_KIND", err)
	}
	// The topics are the contract's names, which are the ones fxts_trading
	// consumes from, so a deployment that says nothing reaches it (docs/adr/fxts_gateway/0010).
	if TopicOrders != wire.TopicOrders || TopicAccounts != wire.TopicAccounts ||
		TopicTrades != wire.TopicTrades || TopicQuotes != wire.TopicQuotes {
		t.Errorf("topic defaults = %q/%q/%q/%q, want %q/%q/%q/%q",
			TopicOrders, TopicAccounts, TopicTrades, TopicQuotes,
			wire.TopicOrders, wire.TopicAccounts, wire.TopicTrades, wire.TopicQuotes)
	}
	// Each stream is read whole by this instance, so each group name carries its
	// id (docs/adr/fxts_gateway/0007).
	if GroupTrades != "fxts-gateway-trades-"+InstanceID || GroupQuotes != "fxts-gateway-quotes-"+InstanceID {
		t.Errorf("groups = %q/%q, want names carrying instance %q", GroupTrades, GroupQuotes, InstanceID)
	}
	if InstanceID == "" {
		t.Error("InstanceID is empty; a group name with no instance in it collides between deployments")
	}
}

// TestLoadRefusesMissingTradingDatabase pins that fxts_trading's database is
// required: GET /accounts and GET /orders have nothing else to answer from, so a
// deployment that forgot it would serve errors forever.
func TestLoadRefusesMissingTradingDatabase(t *testing.T) {
	baseEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "")

	if err := Load(); err == nil || !strings.Contains(err.Error(), "TRADING_DATABASE_URL") {
		t.Errorf("Load with no TRADING_DATABASE_URL = %v, want an error naming it", err)
	}
}

// TestLoadRefusesIncompleteBroker pins what the platform rule checks for a kind
// that is named: each transport needs its own endpoints, and guessing one would
// publish somewhere nobody reads. Naming MQ_KIND is enough to trigger the check
// even though this service can load without a broker, and PULSAR_ADMIN_URL is part
// of it because the gate asks the admin API whether the topics exist
// (docs/adr/fxts_common/0009).
func TestLoadRefusesIncompleteBroker(t *testing.T) {
	baseEnv(t)

	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "")
	if err := Load(); err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Errorf("Load(kafka, no brokers) = %v, want an error naming KAFKA_BROKERS", err)
	}

	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("PULSAR_URL", "")
	if err := Load(); err == nil || !strings.Contains(err.Error(), "PULSAR_URL") {
		t.Errorf("Load(pulsar, no URL) = %v, want an error naming PULSAR_URL", err)
	}
	t.Setenv("PULSAR_URL", "pulsar://localhost:6650")
	t.Setenv("PULSAR_ADMIN_URL", "")
	if err := Load(); err == nil || !strings.Contains(err.Error(), "PULSAR_ADMIN_URL") {
		t.Errorf("Load(pulsar, no admin URL) = %v, want an error naming PULSAR_ADMIN_URL", err)
	}
	t.Setenv("PULSAR_ADMIN_URL", "http://localhost:8082")
	if err := Load(); err != nil {
		t.Fatalf("Load(pulsar, complete) = %v, want success", err)
	}
	if err := RequireMQ(); err != nil {
		t.Errorf("RequireMQ(pulsar) = %v, want nil", err)
	}
}

// TestTopicsAreTheContractUnlessOverridden pins both halves of the new rule: a
// deployment that names nothing publishes and reads where fxts_trading does, and an
// override still wins — including for accountctl, which needs only the account
// topic and must not be blocked by a topic it never publishes to.
func TestTopicsAreTheContractUnlessOverridden(t *testing.T) {
	baseEnv(t)

	t.Setenv("TOPIC_ACCOUNTS", "custom.accounts")
	t.Setenv("TOPIC_ORDERS", "")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if TopicAccounts != "custom.accounts" {
		t.Errorf("TopicAccounts = %q, want the override", TopicAccounts)
	}
	if TopicOrders != wire.TopicOrders {
		t.Errorf("TopicOrders = %q, want %q: accountctl must not need TOPIC_ORDERS at all",
			TopicOrders, wire.TopicOrders)
	}
}

// TestLoadRefusesAnEmptyBrokerEntry pins the shared list rule: an empty entry is a
// typo in a list of endpoints, so a value this service used to trim into a shorter
// list now stops the process instead (docs/adr/fxts_gateway/0010).
func TestLoadRefusesAnEmptyBrokerEntry(t *testing.T) {
	baseEnv(t)
	t.Setenv("MQ_KIND", "kafka")

	for _, value := range []string{"localhost:9092,", "localhost:9092,,localhost:9093", ",,"} {
		t.Setenv("KAFKA_BROKERS", value)
		if err := Load(); err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
			t.Errorf("Load(KAFKA_BROKERS=%q) = %v, want an error naming it", value, err)
		}
	}
}

// TestStreamGroupRefusesTradingsNamespace pins the rule that stays local to this
// service: a gateway pointed into fxts_trading's own queue consumes messages meant
// for its workers, so every stream would be silently partial.
func TestStreamGroupRefusesTradingsNamespace(t *testing.T) {
	baseEnv(t)

	t.Setenv("GROUP_TRADES", "fxts-trading-orders")
	t.Setenv("GROUP_QUOTES", "fxts-gateway-quotes-1")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, err := TradesGroup(); err == nil || !strings.Contains(err.Error(), "fxts-trading-") {
		t.Errorf("TradesGroup(fxts-trading-orders) = %v, want an error naming the namespace", err)
	}
	if group, err := QuotesGroup(); err != nil || group != "fxts-gateway-quotes-1" {
		t.Errorf("QuotesGroup = %q %v, want the name as set", group, err)
	}
}

// TestLoadRefusesBadMQKind pins the difference between an absent MQ_KIND, which is
// a deployment choice, and a misspelled one, which is a typo someone meant.
func TestLoadRefusesBadMQKind(t *testing.T) {
	baseEnv(t)

	for _, value := range []string{"redpanda", "kafkas", "kafka,pulsar", "rabbitmq", "KAFKA2"} {
		t.Setenv("MQ_KIND", value)
		if err := Load(); err == nil || !strings.Contains(err.Error(), "MQ_KIND") {
			t.Errorf("Load(MQ_KIND=%q) = %v, want an error naming MQ_KIND", value, err)
		}
	}
	// The two real kinds are accepted in any case, and around whitespace: the
	// value usually comes from a compose file where it is easy to pad.
	for _, value := range []string{"kafka", "KAFKA", " pulsar ", "Pulsar\t"} {
		t.Setenv("MQ_KIND", value)
		t.Setenv("KAFKA_BROKERS", "localhost:9092")
		t.Setenv("PULSAR_URL", "pulsar://localhost:6650")
		t.Setenv("PULSAR_ADMIN_URL", "http://localhost:8082")
		if err := Load(); err != nil {
			t.Errorf("Load(MQ_KIND=%q) = %v, want success", value, err)
		}
	}
}

// TestLoadSweepIntervalOff pins the rule that an interval of 0 is a legal way to
// switch the purge worker off, rather than an error.
func TestLoadSweepIntervalOff(t *testing.T) {
	baseEnv(t)
	t.Setenv("TOKEN_SWEEP_INTERVAL", "0")

	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if TokenSweepInterval != 0 {
		t.Errorf("TokenSweepInterval = %v, want 0", TokenSweepInterval)
	}
}

// TestLoadRefusesBadSweepInterval pins the fatal-typo rule: defaulting a
// malformed duration is how a cleanup job silently never runs.
func TestLoadRefusesBadSweepInterval(t *testing.T) {
	baseEnv(t)

	for _, value := range []string{"5", "-5m", "abc"} {
		t.Setenv("TOKEN_SWEEP_INTERVAL", value)
		if err := Load(); err == nil || !strings.Contains(err.Error(), "TOKEN_SWEEP_INTERVAL") {
			t.Errorf("Load(TOKEN_SWEEP_INTERVAL=%q) = %v, want an error naming it", value, err)
		}
	}
}

// TestLoadRefusesMissingKeys pins the fatal-key rule: a hard-coded fallback
// secret would let anyone mint an access token.
func TestLoadRefusesMissingKeys(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://x@y/z")
	t.Setenv("TRADING_DATABASE_URL", "postgres://x@y/z")
	t.Setenv("JWT_KEY", "")
	t.Setenv("JWT_REFRESH_KEY", hexKey)

	if err := Load(); err == nil {
		t.Fatal("Load with no JWT_KEY succeeded, want an error")
	} else if !strings.Contains(err.Error(), "JWT_KEY") {
		t.Errorf("Load error = %v, want it to name JWT_KEY", err)
	}

	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", "")
	if err := Load(); err == nil || !strings.Contains(err.Error(), "JWT_REFRESH_KEY") {
		t.Errorf("Load with no JWT_REFRESH_KEY = %v, want an error naming JWT_REFRESH_KEY", err)
	}

	t.Setenv("JWT_REFRESH_KEY", hexKey)
	t.Setenv("DATABASE_URL", "")
	if err := Load(); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("Load with no DATABASE_URL = %v, want an error naming DATABASE_URL", err)
	}
}

// TestLoadRefusesZeroStreamKnobs pins why these three durations are not read with
// the shared "0 means off" rule: each one bounds something that must not stop
// happening, so a zero is a mistake rather than a mode.
func TestLoadRefusesZeroStreamKnobs(t *testing.T) {
	baseEnv(t)

	for _, name := range []string{"WS_PING_INTERVAL", "WS_QUOTE_MAX_AGE", "WS_QUOTE_MAX_SKEW"} {
		t.Setenv(name, "0")
		if err := Load(); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("Load(%s=0) = %v, want an error naming it", name, err)
		}
		t.Setenv(name, "")
	}
}

func TestKeyFromEnv(t *testing.T) {
	t.Setenv("KEY", hexKey)
	key, err := keyFromEnv("KEY")
	if err != nil {
		t.Fatalf("keyFromEnv: %v", err)
	}
	if len(key) != 32 || key[0] != 0x01 || key[1] != 0x23 || key[31] != 0xef {
		t.Errorf("key = %x, want 32 decoded bytes", key)
	}

	// Extra characters beyond the first 64 are ignored, so a key can carry a
	// version suffix.
	t.Setenv("KEY", hexKey+"deadbeef")
	if key, err := keyFromEnv("KEY"); err != nil || len(key) != 32 {
		t.Errorf("keyFromEnv(68 chars) = %x, %v, want 32 bytes", key, err)
	}

	for name, value := range map[string]string{
		"SHORT":  "abc",
		"NOKEY":  "",
		"NOTHEX": strings.Repeat("z", 64),
	} {
		t.Setenv(name, value)
		if _, err := keyFromEnv(name); err == nil {
			t.Errorf("keyFromEnv(%s=%q) accepted, want an error", name, value)
		}
	}
}
