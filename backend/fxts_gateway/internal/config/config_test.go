package config

import (
	"strings"
	"testing"
	"time"
)

const hexKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// baseEnv sets the three values Load has no fallback for, so a test that is about
// some other variable does not have to repeat them.
func baseEnv(t *testing.T) {
	t.Helper()
	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", hexKey)
	t.Setenv("DATABASE_URL", "postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable")
}

func TestLoad(t *testing.T) {
	baseEnv(t)
	t.Setenv("JWT_REFRESH_KEY", strings.Repeat("f", 64))
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("PORT", "9000")
	t.Setenv("DB_MAX_CONNS", "3")
	t.Setenv("ADMIN_USERNAME", "rootadmin")
	t.Setenv("ADMIN_PASSWORD", "admin-password-1")
	t.Setenv("TOKEN_SWEEP_INTERVAL", "30s")
	t.Setenv("TRADING_DATABASE_URL", "postgres://fxts_gateway:read@127.0.0.1:5433/fxts_trading?sslmode=disable")
	t.Setenv("TRADING_DB_MAX_CONNS", "2")
	t.Setenv("ORDER_RATE_PER_USER_PER_SEC", "2")
	t.Setenv("MQ_KIND", "KAFKA")
	t.Setenv("KAFKA_BROKERS", "localhost:9092, localhost:9093 ,")
	t.Setenv("TOPIC_ORDERS", "fx.orders")
	t.Setenv("TOPIC_ACCOUNTS", "fx.accounts")

	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(JwtKey) != 32 || len(RefreshKey) != 32 {
		t.Errorf("key lengths = %d/%d, want 32/32", len(JwtKey), len(RefreshKey))
	}
	if DatabaseURL == "" || Host != "127.0.0.1" || Port != "9000" || MaxConns != 3 {
		t.Errorf("Host=%q Port=%q MaxConns=%d DatabaseURL=%q", Host, Port, MaxConns, DatabaseURL)
	}
	if AdminUsername != "rootadmin" || AdminPassword != "admin-password-1" {
		t.Errorf("admin credentials = %q/%q", AdminUsername, AdminPassword)
	}
	if TokenSweepInterval != 30*time.Second {
		t.Errorf("TokenSweepInterval = %v, want 30s", TokenSweepInterval)
	}
	if TradingDatabaseURL == "" || TradingDBMaxConns != 2 || OrderRatePerUserPerSec != 2 {
		t.Errorf("TradingDatabaseURL=%q TradingDBMaxConns=%d OrderRate=%d", TradingDatabaseURL, TradingDBMaxConns, OrderRatePerUserPerSec)
	}
	// MQ_KIND is matched case-insensitively, and the broker list drops the empty
	// entries a trailing comma or a space leaves behind.
	if MQKind != MQKafka || len(KafkaBrokers) != 2 || KafkaBrokers[1] != "localhost:9093" {
		t.Errorf("MQKind=%q brokers=%v", MQKind, KafkaBrokers)
	}
	if TopicOrders != "fx.orders" || TopicAccounts != "fx.accounts" {
		t.Errorf("topics = %q/%q", TopicOrders, TopicAccounts)
	}
	if err := RequireMQ(); err != nil {
		t.Errorf("RequireMQ with a complete kafka setup = %v, want nil", err)
	}
}

func TestLoadDefaults(t *testing.T) {
	baseEnv(t)
	for _, name := range []string{
		"HOST", "PORT", "DB_MAX_CONNS", "ADMIN_USERNAME", "ADMIN_PASSWORD", "TOKEN_SWEEP_INTERVAL",
		"TRADING_DATABASE_URL", "TRADING_DB_MAX_CONNS", "ORDER_RATE_PER_USER_PER_SEC",
		"MQ_KIND", "KAFKA_BROKERS", "PULSAR_URL", "TOPIC_ORDERS", "TOPIC_ACCOUNTS",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("TRADING_DATABASE_URL", "postgres://fxts_gateway:read@db:5433/fxts_trading")

	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if Host != "0.0.0.0" || Port != "8080" || MaxConns != 10 {
		t.Errorf("defaults = %q:%q maxConns=%d, want 0.0.0.0:8080 maxConns=10", Host, Port, MaxConns)
	}
	if AdminUsername != "" || AdminPassword != "" {
		t.Errorf("admin credentials = %q/%q, want empty", AdminUsername, AdminPassword)
	}
	if TokenSweepInterval != TokenSweepIntervalDefault {
		t.Errorf("TokenSweepInterval = %v, want %v", TokenSweepInterval, TokenSweepIntervalDefault)
	}
	if TradingDBMaxConns != TradingDBMaxConnsDefault || OrderRatePerUserPerSec != OrderRateDefault {
		t.Errorf("TradingDBMaxConns=%d OrderRate=%d, want %d/%d", TradingDBMaxConns, OrderRatePerUserPerSec, TradingDBMaxConnsDefault, OrderRateDefault)
	}
	// An unset MQ_KIND is a deployment that does not publish: Load accepts it, and
	// RequireMQ is what refuses.
	if MQKind != "" || KafkaBrokers != nil || TopicOrders != "" {
		t.Errorf("MQ defaults = %q/%v/%q, want empty", MQKind, KafkaBrokers, TopicOrders)
	}
	if err := RequireMQ(); err == nil || !strings.Contains(err.Error(), "MQ_KIND") {
		t.Errorf("RequireMQ with no MQ_KIND = %v, want an error naming MQ_KIND", err)
	}
	if _, err := OrderTopic(); err == nil || !strings.Contains(err.Error(), "TOPIC_ORDERS") {
		t.Errorf("OrderTopic with no TOPIC_ORDERS = %v, want an error naming it", err)
	}
	if _, err := AccountTopic(); err == nil || !strings.Contains(err.Error(), "TOPIC_ACCOUNTS") {
		t.Errorf("AccountTopic with no TOPIC_ACCOUNTS = %v, want an error naming it", err)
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

// TestRequireMQPerDriver pins the two settings a publishing process needs beyond
// MQ_KIND. Each driver needs its own endpoint, and guessing one would publish
// somewhere nobody reads.
func TestRequireMQPerDriver(t *testing.T) {
	baseEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "postgres://x@y/z")

	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := RequireMQ(); err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Errorf("RequireMQ(kafka, no brokers) = %v, want an error naming KAFKA_BROKERS", err)
	}

	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("PULSAR_URL", "")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := RequireMQ(); err == nil || !strings.Contains(err.Error(), "PULSAR_URL") {
		t.Errorf("RequireMQ(pulsar, no URL) = %v, want an error naming PULSAR_URL", err)
	}
	t.Setenv("PULSAR_URL", "pulsar://localhost:6650")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := RequireMQ(); err != nil {
		t.Errorf("RequireMQ(pulsar) = %v, want nil", err)
	}
}

// TestTopicsAreSeparate pins why accountctl does not need TOPIC_ORDERS: a script
// that only creates accounts must not be blocked by a topic it never publishes to,
// and vice versa.
func TestTopicsAreSeparate(t *testing.T) {
	baseEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "postgres://x@y/z")

	t.Setenv("TOPIC_ACCOUNTS", "fx.accounts")
	t.Setenv("TOPIC_ORDERS", "")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if topic, err := AccountTopic(); err != nil || topic != "fx.accounts" {
		t.Errorf("AccountTopic = %q %v, want fx.accounts", topic, err)
	}
	if _, err := OrderTopic(); err == nil {
		t.Error("OrderTopic with no TOPIC_ORDERS accepted, want an error")
	}

	t.Setenv("TOPIC_ACCOUNTS", "")
	t.Setenv("TOPIC_ORDERS", "fx.orders")
	if err := Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if topic, err := OrderTopic(); err != nil || topic != "fx.orders" {
		t.Errorf("OrderTopic = %q %v, want fx.orders", topic, err)
	}
	if _, err := AccountTopic(); err == nil {
		t.Error("AccountTopic with no TOPIC_ACCOUNTS accepted, want an error")
	}
}

// TestLoadRefusesBadMQKind pins the difference between an absent MQ_KIND, which is
// a deployment choice, and a misspelled one, which is a typo someone meant.
func TestLoadRefusesBadMQKind(t *testing.T) {
	baseEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "postgres://x@y/z")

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
		if err := Load(); err != nil {
			t.Errorf("Load(MQ_KIND=%q) = %v, want success", value, err)
		}
	}
}

// TestLoadSweepIntervalOff pins the rule that an interval of 0 is a legal way to
// switch the purge worker off, rather than an error.
func TestLoadSweepIntervalOff(t *testing.T) {
	baseEnv(t)
	t.Setenv("TRADING_DATABASE_URL", "postgres://x@y/z")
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
	t.Setenv("TRADING_DATABASE_URL", "postgres://x@y/z")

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

func TestIntFromEnv(t *testing.T) {
	t.Setenv("N", "")
	if n, err := intFromEnv("N", 10); err != nil || n != 10 {
		t.Errorf("intFromEnv(empty) = %d, %v, want 10", n, err)
	}
	t.Setenv("N", "4")
	if n, err := intFromEnv("N", 10); err != nil || n != 4 {
		t.Errorf("intFromEnv(4) = %d, %v, want 4", n, err)
	}

	for _, value := range []string{"0", "-1", "abc", "1.5"} {
		t.Setenv("N", value)
		if _, err := intFromEnv("N", 10); err == nil {
			t.Errorf("intFromEnv(%q) accepted, want an error", value)
		}
	}
}

func TestDurationFromEnv(t *testing.T) {
	t.Setenv("D", "")
	if d, err := durationFromEnv("D", time.Minute); err != nil || d != time.Minute {
		t.Errorf("durationFromEnv(empty) = %v, %v, want %v", d, err, time.Minute)
	}
	t.Setenv("D", "2s")
	if d, err := durationFromEnv("D", time.Minute); err != nil || d != 2*time.Second {
		t.Errorf("durationFromEnv(2s) = %v, %v, want 2s", d, err)
	}
	// 0 is a legal value: it means the sweep worker does not start.
	t.Setenv("D", "0")
	if d, err := durationFromEnv("D", time.Minute); err != nil || d != 0 {
		t.Errorf("durationFromEnv(0) = %v, %v, want 0", d, err)
	}

	for _, value := range []string{"-5m", "5", "abc", "1ms-x"} {
		t.Setenv("D", value)
		if _, err := durationFromEnv("D", time.Minute); err == nil {
			t.Errorf("durationFromEnv(%q) accepted, want an error", value)
		}
	}
}
