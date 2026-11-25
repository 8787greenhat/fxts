package config

import (
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"fxts_gateway/internal/logger"
)

const (
	AccessTokenTTL  = 15 * time.Minute
	RefreshTokenTTL = 7 * 24 * time.Hour

	// TokenSweepIntervalDefault is how often expired refresh tokens are purged.
	// One row per user keeps the table small, so five minutes is cleanup, not a
	// pressure valve.
	TokenSweepIntervalDefault = 5 * time.Minute

	// MQ kinds accepted by MQ_KIND, the same two fxts_trading compiles in.
	MQKafka  = "kafka"
	MQPulsar = "pulsar"

	// TradingDBMaxConnsDefault is the ceiling on the read-only pool against
	// fxts_trading. Every request against it is one query, and the role
	// fxts_trading grants (scripts/readonly-role.sql) has its own connection
	// limit of 20, so a bigger pool here would only lose connections faster.
	TradingDBMaxConnsDefault = 5

	// OrderRateDefault is how many order commands one user may publish per
	// second. It is a guard against a runaway client, not a throughput target:
	// trading executes commands as fast as the topic delivers them.
	OrderRateDefault = 5
)

// Loaded process configuration. Load populates these before the server starts;
// they stay empty during `go test` unless a test calls Load itself.
var (
	JwtKey        []byte
	RefreshKey    []byte
	DatabaseURL   string
	Host          string
	Port          string
	MaxConns      int
	AdminUsername string
	AdminPassword string
	// TokenSweepInterval is how often to purge expired refresh tokens; zero
	// means the purge worker does not run at all.
	TokenSweepInterval time.Duration

	// MQ settings. Load accepts an absent MQ_KIND, because the account API works
	// without a broker; an entrypoint that publishes calls RequireMQ, which
	// refuses to start instead of answering 503 on every order.
	MQKind        string
	KafkaBrokers  []string
	PulsarURL     string
	TopicOrders   string
	TopicAccounts string

	// TradingDatabaseURL is fxts_trading's database, read through the
	// gateway_* views as a role that cannot write. It is required: GET /accounts
	// and GET /orders have nothing else to answer from.
	TradingDatabaseURL string
	TradingDBMaxConns  int

	// OrderRatePerUserPerSec is the per-user ceiling on POST /orders, enforced by
	// internal/handler before the request reaches the order service.
	OrderRatePerUserPerSec int
)

// Load reads configuration from the environment. Signing keys, this service's
// database URL and fxts_trading's database URL have no fallback: a hard-coded
// secret would let anyone mint an access token, and a read pool that points at
// nothing means every account and order read fails.
//
// The MQ settings are not required here. Load answers for every entrypoint;
// RequireMQ is what a process that publishes calls, and the topics it needs are
// OrderTopic and AccountTopic.
func Load() error {
	jwtKey, err := keyFromEnv("JWT_KEY")
	if err != nil {
		return err
	}
	refreshKey, err := keyFromEnv("JWT_REFRESH_KEY")
	if err != nil {
		return err
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("config: DATABASE_URL is not set")
	}
	maxConns, err := intFromEnv("DB_MAX_CONNS", 10)
	if err != nil {
		return err
	}
	sweepInterval, err := durationFromEnv("TOKEN_SWEEP_INTERVAL", TokenSweepIntervalDefault)
	if err != nil {
		return err
	}
	tradingDSN := os.Getenv("TRADING_DATABASE_URL")
	if tradingDSN == "" {
		return fmt.Errorf("config: TRADING_DATABASE_URL is not set")
	}
	tradingConns, err := intFromEnv("TRADING_DB_MAX_CONNS", TradingDBMaxConnsDefault)
	if err != nil {
		return err
	}
	orderRate, err := intFromEnv("ORDER_RATE_PER_USER_PER_SEC", OrderRateDefault)
	if err != nil {
		return err
	}
	// MQ_KIND is allowed to be absent here. A typo is not: an unset kind means
	// "this deployment does not publish", a wrong one means someone meant to.
	kind := strings.ToLower(strings.TrimSpace(os.Getenv("MQ_KIND")))
	if kind != "" && kind != MQKafka && kind != MQPulsar {
		return fmt.Errorf("config: MQ_KIND must be %q or %q, got %q", MQKafka, MQPulsar, kind)
	}
	kafkaBrokers := csvFromEnv("KAFKA_BROKERS")

	JwtKey = jwtKey
	RefreshKey = refreshKey
	DatabaseURL = dsn
	Host = stringFromEnv("HOST", "0.0.0.0")
	Port = stringFromEnv("PORT", "8080")
	MaxConns = maxConns
	AdminUsername = os.Getenv("ADMIN_USERNAME")
	AdminPassword = os.Getenv("ADMIN_PASSWORD")
	TokenSweepInterval = sweepInterval
	MQKind = kind
	KafkaBrokers = kafkaBrokers
	PulsarURL = os.Getenv("PULSAR_URL")
	TopicOrders = os.Getenv("TOPIC_ORDERS")
	TopicAccounts = os.Getenv("TOPIC_ACCOUNTS")
	TradingDatabaseURL = tradingDSN
	TradingDBMaxConns = tradingConns
	OrderRatePerUserPerSec = orderRate
	return nil
}

// RequireMQ checks the driver settings for a process that publishes. Unlike the
// rest of Load, this one is fatal: a gateway that cannot reach the broker cannot
// accept an order, and starting anyway would mean answering 503 forever.
func RequireMQ() error {
	if MQKind == "" {
		return fmt.Errorf("config: MQ_KIND is not set (expected %q or %q)", MQKafka, MQPulsar)
	}
	if MQKind == MQKafka && len(KafkaBrokers) == 0 {
		return fmt.Errorf("config: KAFKA_BROKERS is not set")
	}
	if MQKind == MQPulsar && PulsarURL == "" {
		return fmt.Errorf("config: PULSAR_URL is not set")
	}
	return nil
}

// OrderTopic is the topic POST /orders publishes to. There is no default: fxts_trading
// owns the topic names, and a gateway that guessed one would publish into a topic
// nobody reads.
func OrderTopic() (string, error) {
	if TopicOrders == "" {
		return "", fmt.Errorf("config: TOPIC_ORDERS is not set")
	}
	return TopicOrders, nil
}

// AccountTopic is the topic cmd/accountctl publishes account creation to. It is a
// separate question from OrderTopic: the script never places an order, so it must
// not be blocked by a missing TOPIC_ORDERS.
func AccountTopic() (string, error) {
	if TopicAccounts == "" {
		return "", fmt.Errorf("config: TOPIC_ACCOUNTS is not set")
	}
	return TopicAccounts, nil
}

// keyFromEnv reads a 64-char hex secret and decodes it to 32 raw bytes.
func keyFromEnv(name string) ([]byte, error) {
	v := os.Getenv(name)
	if v == "" {
		return nil, fmt.Errorf("config: %s is not set", name)
	}
	if len(v) < 64 {
		return nil, fmt.Errorf("config: %s must be at least 64 hex chars, got %d", name, len(v))
	}
	key, err := hex.DecodeString(v[:64])
	if err != nil {
		return nil, fmt.Errorf("config: %s is not a valid hex string: %w", name, err)
	}
	logger.L.Info("config: " + name + " loaded")
	return key, nil
}

func stringFromEnv(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// csvFromEnv splits a comma-separated list, dropping empty entries so "a,,b" and
// "a, b" both read as two brokers. There is nothing to get wrong here: a malformed
// host is the broker's problem when it connects, not this parser's.
func csvFromEnv(name string) []string {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func intFromEnv(name string, fallback int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("config: %s must be a positive integer, got %q", name, v)
	}
	return n, nil
}

// durationFromEnv reads a Go duration, such as "5m". Zero is a legal value and
// means "off". A typo is fatal rather than defaulted: a silently ignored
// interval is how a cleanup job ends up never running.
func durationFromEnv(name string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a duration such as 5m or 0, got %q", name, v)
	}
	if d < 0 {
		return 0, fmt.Errorf("config: %s must not be negative, got %q", name, v)
	}
	return d, nil
}
