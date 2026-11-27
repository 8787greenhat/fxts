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

	// WSMaxConnectionsDefault is the ceiling on open streams in this process.
	// Every one of them is a goroutine pair and a bounded queue, so the cap is
	// memory rather than fairness: a gateway that ran out of memory mid-market
	// stops streaming everything, which is worse than refusing one connection.
	WSMaxConnectionsDefault = 1000

	// WSTradesMaxPerUserDefault is how many trade streams one user may have open
	// at once. A client that needs more than a handful is either a misconfigured
	// proxy loop or someone reading other users' events they do not own, and both
	// are refused rather than tolerated.
	WSTradesMaxPerUserDefault = 4

	// WSSendQueueMaxDefault is how many frames may wait behind a slow connection
	// before the oldest is dropped. It is per connection, so one client that has
	// stopped reading costs this much and nothing more: the consumer never waits
	// for a socket.
	WSSendQueueMaxDefault = 256

	// WSPingIntervalDefault is how often a stream asks whether its peer is still
	// there. A connection whose pong never arrives is closed, which is what keeps
	// a client that vanished without a close frame from holding a stream slot
	// forever. 30s is also below the proxy_read_timeout docs/PRODUCTION.md sets
	// for /ws/, so a quiet quote stream is not cut off by the proxy.
	WSPingIntervalDefault = 30 * time.Second

	// WSQuoteMaxAgeDefault is how old a quote may be and still be offered as a
	// snapshot when a connection opens. A price older than this is not a market,
	// and showing one as if it were is worse than showing nothing.
	WSQuoteMaxAgeDefault = time.Second

	// WSQuoteMaxSkewDefault is how far ahead of this process a quote batch may be
	// stamped. Beyond it the batch is discarded, as fxts_trading discards it: a
	// producer with a broken clock must not be able to pin a snapshot that never
	// ages out.
	WSQuoteMaxSkewDefault = 5 * time.Second

	// InstanceIDDefault is the suffix a group name gets when the host names no
	// instance. One instance with no hostname is a single group, which is correct.
	InstanceIDDefault = "0"
)

// tradingGroupPrefix is fxts_trading's namespace for its own consumer groups and
// subscriptions. A gateway configured into it would join trading's queues and
// consume messages meant for trading's workers — a deployment that streams a
// fraction of everything while looking healthy.
const tradingGroupPrefix = "fxts-trading-"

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
	// TopicTrades and TopicQuotes are what the two live streams read. Like the
	// topics this service publishes, they have no default: fxts_trading owns the
	// names, and a gateway that guessed one would stream nothing.
	TopicTrades string
	TopicQuotes string

	// GroupTrades and GroupQuotes name this instance's consumer group on Kafka and
	// its subscription on Pulsar. They default to a name that includes
	// InstanceID, because a shared group would hand each instance a share of a
	// topic and a stream that is silently partial is not a stream (docs/adr/0007).
	GroupTrades string
	GroupQuotes string
	// InstanceID distinguishes this process from the others reading the same
	// topics. It defaults to the hostname.
	InstanceID string

	// The live-stream limits, all of them per process rather than per request.
	WSMaxConnections   int
	WSTradesMaxPerUser int
	WSSendQueueMax     int
	WSPingInterval     time.Duration
	WSQuoteMaxAge      time.Duration
	WSQuoteMaxSkew     time.Duration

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
// OrderTopic, TradesTopic and QuotesTopic. The group names always resolve,
// because they default to a name carrying this instance's id.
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
	maxStreams, err := intFromEnv("WS_MAX_CONNECTIONS", WSMaxConnectionsDefault)
	if err != nil {
		return err
	}
	tradesPerUser, err := intFromEnv("WS_TRADES_MAX_PER_USER", WSTradesMaxPerUserDefault)
	if err != nil {
		return err
	}
	sendQueue, err := intFromEnv("WS_SEND_QUEUE_MAX", WSSendQueueMaxDefault)
	if err != nil {
		return err
	}
	pingInterval, err := positiveDurationFromEnv("WS_PING_INTERVAL", WSPingIntervalDefault)
	if err != nil {
		return err
	}
	quoteAge, err := positiveDurationFromEnv("WS_QUOTE_MAX_AGE", WSQuoteMaxAgeDefault)
	if err != nil {
		return err
	}
	quoteSkew, err := positiveDurationFromEnv("WS_QUOTE_MAX_SKEW", WSQuoteMaxSkewDefault)
	if err != nil {
		return err
	}
	instanceID := instanceIDFromEnv()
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
	TopicTrades = strings.TrimSpace(os.Getenv("TOPIC_TRADES"))
	TopicQuotes = strings.TrimSpace(os.Getenv("TOPIC_QUOTES"))
	InstanceID = instanceID
	GroupTrades = strings.TrimSpace(stringFromEnv("GROUP_TRADES", "fxts-gateway-trades-"+instanceID))
	GroupQuotes = strings.TrimSpace(stringFromEnv("GROUP_QUOTES", "fxts-gateway-quotes-"+instanceID))
	WSMaxConnections = maxStreams
	WSTradesMaxPerUser = tradesPerUser
	WSSendQueueMax = sendQueue
	WSPingInterval = pingInterval
	WSQuoteMaxAge = quoteAge
	WSQuoteMaxSkew = quoteSkew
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

// TradesTopic is the topic GET /ws/trades reads. There is no default, for the same
// reason OrderTopic has none: fxts_trading owns the name, and a gateway that
// guessed one would stream nothing to every caller while answering 101 upgrades.
func TradesTopic() (string, error) {
	if TopicTrades == "" {
		return "", fmt.Errorf("config: TOPIC_TRADES is not set")
	}
	return TopicTrades, nil
}

// QuotesTopic is the topic GET /ws/quotes reads.
func QuotesTopic() (string, error) {
	if TopicQuotes == "" {
		return "", fmt.Errorf("config: TOPIC_QUOTES is not set")
	}
	return TopicQuotes, nil
}

// TradesGroup names this instance's consumer group on Kafka and its subscription
// on Pulsar for the trade topic.
func TradesGroup() (string, error) {
	return streamGroup(GroupTrades, "GROUP_TRADES")
}

// QuotesGroup is TradesGroup for the quote topic. Both are checked the same way,
// because a gateway instance pointed at trading's group name is a misconfiguration
// no request would ever reveal.
func QuotesGroup() (string, error) {
	return streamGroup(GroupQuotes, "GROUP_QUOTES")
}

// streamGroup refuses a name in fxts_trading's namespace. That prefix is trading's
// own queue: joining it means this instance is consuming commands meant for
// trading's workers, and streaming a share of everything to nobody noticing.
func streamGroup(name, env string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("config: %s is not set", env)
	}
	if strings.HasPrefix(name, tradingGroupPrefix) {
		return "", fmt.Errorf("config: %s must not start with %q: that namespace belongs to fxts_trading's "+
			"own consumers, and joining it consumes their messages", env, tradingGroupPrefix)
	}
	return name, nil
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

// positiveDurationFromEnv reads a Go duration that must be greater than zero. A
// stream knob set to zero is a mistake rather than a mode: no ping interval means
// a client that vanished without a close frame keeps its stream slot forever, and
// no freshness window means the snapshot answers stale prices as if they were live.
func positiveDurationFromEnv(name string, fallback time.Duration) (time.Duration, error) {
	d, err := durationFromEnv(name, fallback)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s must be positive, got %q", name, os.Getenv(name))
	}
	return d, nil
}

// instanceIDFromEnv names this instance for its group names: INSTANCE_ID if set,
// the hostname otherwise, and InstanceIDDefault when the host does not name
// itself. fxts_trading resolves the same precedence, so one deploy gives both
// services matching suffixes and a group name that cannot collide with theirs.
func instanceIDFromEnv() string {
	if v := strings.TrimSpace(os.Getenv("INSTANCE_ID")); v != "" {
		return v
	}
	if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
		return strings.TrimSpace(host)
	}
	return InstanceIDDefault
}
