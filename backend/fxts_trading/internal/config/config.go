// Package config loads process configuration from the environment, following
// fxts_gateway's convention: package-level values filled by Load, a hard error
// on anything we cannot run without, and defaults for everything tunable.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Broker kinds accepted by MQ_KIND. Both implementations are compiled in; the
// environment picks one at startup.
const (
	BrokerKafka  = "kafka"
	BrokerPulsar = "pulsar"
)

var (
	// BrokerKind is "kafka" or "pulsar"; there is no default, a typo must not
	// silently pick a broker we cannot reach.
	BrokerKind string

	KafkaBrokers []string
	PulsarURL    string

	TopicOrders  string
	TopicAccount string
	TopicQuotes  string
	TopicTrades  string

	// GroupOrders and GroupAccount are shared subscription names: partition
	// ownership splits command topics across instances.
	GroupOrders  string
	GroupAccount string
	// GroupQuotes is per-instance so every instance receives every quote
	// message. See docs/adr/0004-quote-fan-out-is-broadcast.md.
	GroupQuotes string

	DatabaseURL string
	MaxConns    int

	// BatchMaxMsgs and BatchMaxAge are the two flush triggers for a partition
	// worker. The age is the deliberate latency cost of batching.
	BatchMaxMsgs int
	BatchMaxAge  time.Duration

	// QueueMaxMsgs bounds a command partition's queue. Full means the broker
	// stops polling, which shows up as consumer lag rather than as memory.
	QueueMaxMsgs int
	// QuoteQueueMax is a drop-oldest ring: a superseded quote message is worth
	// nothing, so the quote path must never block on it.
	QuoteQueueMax int

	// QuoteMaxAge rejects trading against a price we have not seen update.
	QuoteMaxAge time.Duration
	// CmdMaxAge rejects a command whose sender saw a different market.
	CmdMaxAge time.Duration
	// CmdMaxSkew rejects envelopes stamped in the future.
	CmdMaxSkew time.Duration

	// TxTimeout bounds one batch transaction: a lock wait must not hold a
	// partition hostage.
	TxTimeout time.Duration
	// RetryAttempts is how many times an infrastructure failure is retried
	// before the item is reported as INTERNAL.
	RetryAttempts int

	// AccountsMax bounds the account pre-check cache. Below it the bound never
	// binds; it exists so a long-lived process cannot grow without limit.
	AccountsMax int

	InstanceID string
	Host       string
	Port       string
)

// Load reads configuration from the environment. The broker kind, the broker
// endpoint and the database URL have no fallback: guessing any of them means a
// service that looks healthy while writing nothing.
func Load() error {
	kind := strings.ToLower(strings.TrimSpace(os.Getenv("MQ_KIND")))
	if kind == "" {
		return fmt.Errorf("config: MQ_KIND is not set (expected %q or %q)", BrokerKafka, BrokerPulsar)
	}
	if kind != BrokerKafka && kind != BrokerPulsar {
		return fmt.Errorf("config: MQ_KIND must be %q or %q, got %q", BrokerKafka, BrokerPulsar, kind)
	}

	kafkaBrokers, err := csvFromEnv("KAFKA_BROKERS")
	if err != nil {
		return err
	}
	pulsarURL := os.Getenv("PULSAR_URL")
	if kind == BrokerKafka && len(kafkaBrokers) == 0 {
		return fmt.Errorf("config: KAFKA_BROKERS is not set")
	}
	if kind == BrokerPulsar && pulsarURL == "" {
		return fmt.Errorf("config: PULSAR_URL is not set")
	}

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("config: DATABASE_URL is not set")
	}

	maxConns, err := intFromEnv("DB_MAX_CONNS", 16)
	if err != nil {
		return err
	}
	batchMsgs, err := intFromEnv("BATCH_MAX_MSGS", 100)
	if err != nil {
		return err
	}
	batchAge, err := durationFromEnv("BATCH_MAX_AGE", 5*time.Millisecond)
	if err != nil {
		return err
	}
	queueMax, err := intFromEnv("QUEUE_MAX_MSGS", 1000)
	if err != nil {
		return err
	}
	quoteQueueMax, err := intFromEnv("QUOTE_QUEUE_MAX", 512)
	if err != nil {
		return err
	}
	quoteMaxAge, err := durationFromEnv("QUOTE_MAX_AGE", time.Second)
	if err != nil {
		return err
	}
	cmdMaxAge, err := durationFromEnv("CMD_MAX_AGE", 30*time.Second)
	if err != nil {
		return err
	}
	cmdMaxSkew, err := durationFromEnv("CMD_MAX_SKEW", 5*time.Second)
	if err != nil {
		return err
	}
	txTimeout, err := durationFromEnv("TX_TIMEOUT", 5*time.Second)
	if err != nil {
		return err
	}
	retries, err := intFromEnv("RETRY_ATTEMPTS", 3)
	if err != nil {
		return err
	}
	accountsMax, err := intFromEnv("ACCOUNTS_MAX", 100_000)
	if err != nil {
		return err
	}

	BrokerKind = kind
	KafkaBrokers = kafkaBrokers
	PulsarURL = pulsarURL
	TopicOrders = stringFromEnv("TOPIC_ORDERS", "fx.orders")
	TopicAccount = stringFromEnv("TOPIC_ACCOUNTS", "fx.accounts")
	TopicQuotes = stringFromEnv("TOPIC_QUOTES", "fx.quotes")
	TopicTrades = stringFromEnv("TOPIC_TRADES", "fx.trades")
	GroupOrders = stringFromEnv("GROUP_ORDERS", "fxts-trading-orders")
	GroupAccount = stringFromEnv("GROUP_ACCOUNTS", "fxts-trading-accounts")
	GroupQuotes = stringFromEnv("GROUP_QUOTES", "fxts-trading-quotes-"+instanceID())
	DatabaseURL = dsn
	MaxConns = maxConns
	BatchMaxMsgs = batchMsgs
	BatchMaxAge = batchAge
	QueueMaxMsgs = queueMax
	QuoteQueueMax = quoteQueueMax
	QuoteMaxAge = quoteMaxAge
	CmdMaxAge = cmdMaxAge
	CmdMaxSkew = cmdMaxSkew
	TxTimeout = txTimeout
	RetryAttempts = retries
	AccountsMax = accountsMax
	InstanceID = instanceID()
	Host = stringFromEnv("HOST", "0.0.0.0")
	Port = stringFromEnv("PORT", "8081")
	return nil
}

// instanceID identifies this process for the per-instance quote subscription.
func instanceID() string {
	if v := os.Getenv("INSTANCE_ID"); v != "" {
		return v
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "0"
}

func stringFromEnv(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func csvFromEnv(name string) ([]string, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return nil, nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, fmt.Errorf("config: %s has an empty entry", name)
		}
		out = append(out, p)
	}
	return out, nil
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

// durationFromEnv reads a Go duration such as "5ms". A typo is fatal rather
// than defaulted: a silently ignored interval is how a flush window ends up
// never firing.
func durationFromEnv(name string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("config: %s must be a non-negative duration such as 5ms, got %q", name, v)
	}
	return d, nil
}
