// Package config loads process configuration from the environment, following
// fxts_trading's convention: package-level values filled by Load, a hard error on
// anything we cannot run without, and defaults for everything tunable.
//
// Three values have no fallback — the broker kind, the broker endpoints and the
// trading database URL — because a risk engine that guesses where its prices and
// its balances come from looks healthy while deciding nothing at all.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

// BrokerKafka and BrokerPulsar are the two MQ_KIND values this service accepts.
// Both adapters are compiled in and the environment picks one, as in trading;
// docs/adr/0006 is why there are two.
const (
	BrokerKafka  = "kafka"
	BrokerPulsar = "pulsar"
)

var (
	// BrokerKind is "kafka" or "pulsar"; there is no default, because a typo that
	// silently picked the other transport is a process reading prices from
	// somewhere nobody meant.
	BrokerKind string

	KafkaBrokers []string
	// PulsarURL is the pulsar:// endpoint.
	PulsarURL string
	// PulsarAdminURL is the broker's HTTP admin endpoint. It is required rather
	// than derived: the gate needs it to ask whether the topics exist, and the
	// consumers need it to ask how far behind their subscriptions are — neither of
	// which the pulsar:// protocol can answer.
	PulsarAdminURL string

	TopicOrders string
	TopicQuotes string
	TopicTrades string

	// GroupTrades is shared: partition ownership splits fx.trades across
	// instances on Kafka, and a shared subscription name does the same on Pulsar.
	// Only one instance is meant to run (docs/adr/0004).
	GroupTrades string
	// GroupQuotes is per-instance so this process receives every quote batch.
	// A shared group would hand each instance a sixth of the prices.
	GroupQuotes string

	// DatabaseURL is trading's Postgres. The gateway's database is never
	// opened: gateway_accounts and gateway_orders are trading's views, and
	// reading a second copy of the book would decide against a stale one.
	DatabaseURL string
	MaxConns    int

	// StopoutLevel is the Margin Level at or below which positions are closed.
	// One threshold, and no margin-call warning: see GLOSSARY.md.
	StopoutLevel decimal.Decimal

	// SyncInterval is how often the in-memory view is reconciled against the
	// database. It is also the window a gap in fx.trades is repaired within.
	SyncInterval time.Duration

	// QuoteMaxAge is how old a held quote may be and still price a position.
	// Beyond it the account is Unpriced, which is undecided rather than safe.
	QuoteMaxAge time.Duration

	// QuoteQueueMax is the inbound quote ring's capacity. It is drop-oldest: a
	// superseded batch is worth nothing, so the quote path must never block.
	QuoteQueueMax int

	// CloseMaxAttempts bounds one close_id's publishes. A refusal classified
	// retriable consumes an attempt; exhausting it releases the order to be
	// re-decided with a fresh close_id.
	CloseMaxAttempts int
	// ClosePendingTTL is how long an unanswered close_id stays claimed before
	// the position can be decided again.
	ClosePendingTTL time.Duration

	InstanceID string
	Host       string
	Port       string
)

// Load reads configuration from the environment. A typo in a number or a
// duration is fatal rather than defaulted: a silent STOPOUT_LEVEL=10 would stop
// out the whole book on the first tick.
func Load() error {
	kind := strings.ToLower(strings.TrimSpace(os.Getenv("MQ_KIND")))
	if kind == "" {
		return fmt.Errorf("config: MQ_KIND is not set (expected %q or %q)", BrokerKafka, BrokerPulsar)
	}
	if kind != BrokerKafka && kind != BrokerPulsar {
		return fmt.Errorf("config: MQ_KIND must be %q or %q, got %q", BrokerKafka, BrokerPulsar, kind)
	}

	brokers, err := csvFromEnv("KAFKA_BROKERS")
	if err != nil {
		return err
	}
	if kind == BrokerKafka && len(brokers) == 0 {
		return fmt.Errorf("config: KAFKA_BROKERS is not set")
	}

	pulsarURL := os.Getenv("PULSAR_URL")
	pulsarAdmin := os.Getenv("PULSAR_ADMIN_URL")
	if kind == BrokerPulsar {
		if pulsarURL == "" {
			return fmt.Errorf("config: PULSAR_URL is not set")
		}
		// Not derivable from PULSAR_URL and not optional: the startup gate asks
		// whether the topics already exist and the consumers ask how far behind
		// their subscriptions are, and pulsar:// answers neither (docs/adr/0006).
		if pulsarAdmin == "" {
			return fmt.Errorf("config: PULSAR_ADMIN_URL is not set")
		}
	}

	dsn := os.Getenv("TRADING_DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("config: TRADING_DATABASE_URL is not set")
	}

	level, err := decimalFromEnv("STOPOUT_LEVEL", decimal.RequireFromString("0.5"))
	if err != nil {
		return err
	}
	if !level.IsPositive() || level.GreaterThan(decimal.NewFromInt(1)) {
		return fmt.Errorf("config: STOPOUT_LEVEL must be greater than 0 and at most 1, got %s", level)
	}

	syncInterval, err := durationFromEnv("SYNC_INTERVAL", 60*time.Second)
	if err != nil {
		return err
	}
	if syncInterval <= 0 {
		return fmt.Errorf("config: SYNC_INTERVAL must be positive")
	}
	quoteMaxAge, err := durationFromEnv("QUOTE_MAX_AGE", time.Second)
	if err != nil {
		return err
	}
	quoteQueueMax, err := intFromEnv("QUOTE_QUEUE_MAX", 512)
	if err != nil {
		return err
	}
	attempts, err := intFromEnv("CLOSE_MAX_ATTEMPTS", 3)
	if err != nil {
		return err
	}
	pendingTTL, err := durationFromEnv("CLOSE_PENDING_TTL", 30*time.Second)
	if err != nil {
		return err
	}
	if pendingTTL <= 0 {
		return fmt.Errorf("config: CLOSE_PENDING_TTL must be positive")
	}
	maxConns, err := intFromEnv("DB_MAX_CONNS", 8)
	if err != nil {
		return err
	}

	BrokerKind = kind
	KafkaBrokers = brokers
	PulsarURL = pulsarURL
	PulsarAdminURL = pulsarAdmin
	// Topic names are bare, which on Pulsar means the default tenant and
	// namespace — trading's dev stack. A cluster that names them fully
	// (`persistent://fx/trading/fx.orders`) is spelled fully here as well, and the
	// gate says which name it asked the broker about.
	TopicOrders = stringFromEnv("TOPIC_ORDERS", "fx.orders")
	TopicQuotes = stringFromEnv("TOPIC_QUOTES", "fx.quotes")
	TopicTrades = stringFromEnv("TOPIC_TRADES", "fx.trades")
	GroupTrades = stringFromEnv("GROUP_TRADES", "fxts-risk-trades")
	GroupQuotes = stringFromEnv("GROUP_QUOTES", "fxts-risk-quotes-"+instanceID())
	DatabaseURL = dsn
	MaxConns = maxConns
	StopoutLevel = level
	SyncInterval = syncInterval
	QuoteMaxAge = quoteMaxAge
	QuoteQueueMax = quoteQueueMax
	CloseMaxAttempts = attempts
	ClosePendingTTL = pendingTTL
	InstanceID = instanceID()
	Host = stringFromEnv("HOST", "0.0.0.0")
	// 8083: trading's operational port is 8081 and the gateway's is 8080, so this
	// service is the family's third process with a port. It cannot be 8082 —
	// trading's Pulsar profile maps the broker's admin API to the host's 8082
	// (fxts_trading/compose.yaml), and PULSAR_ADMIN_URL for that stack is
	// `http://localhost:8082`, so a Pulsar-configured riskd would collide with the
	// admin it has to reach. The port a process serves is not the port a transport
	// answers on, and taking the free one means one default works under both broker
	// profiles.
	Port = stringFromEnv("PORT", "8083")
	return nil
}

// instanceID identifies this process for the per-instance quote group. Exactly
// one instance is meant to run, so a hostname is enough to make the group name
// stable across restarts; see docs/adr/0004.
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

// durationFromEnv reads a Go duration such as "60s". A typo is fatal rather than
// defaulted: a silently ignored interval is how a reconcile ends up never firing.
func durationFromEnv(name string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("config: %s must be a non-negative duration such as 60s, got %q", name, v)
	}
	return d, nil
}

// decimalFromEnv reads an exact decimal, quoted or bare. STOPOUT_LEVEL is a
// ratio rather than money, but reading it as a float would make the comparison
// that decides a liquidation depend on binary rounding.
func decimalFromEnv(name string, fallback decimal.Decimal) (decimal.Decimal, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback, nil
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		v = v[1 : len(v)-1]
	}
	d, err := decimal.NewFromString(v)
	if err != nil {
		return decimal.Zero, fmt.Errorf("config: %s must be a decimal number, got %q", name, v)
	}
	return d, nil
}
