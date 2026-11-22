package config

import (
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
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
)

// Load reads configuration from the environment. Signing keys and the database
// URL have no fallback: a hard-coded secret would let anyone mint an access
// token, and a database we cannot reach means no request can succeed.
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

	JwtKey = jwtKey
	RefreshKey = refreshKey
	DatabaseURL = dsn
	Host = stringFromEnv("HOST", "0.0.0.0")
	Port = stringFromEnv("PORT", "8080")
	MaxConns = maxConns
	AdminUsername = os.Getenv("ADMIN_USERNAME")
	AdminPassword = os.Getenv("ADMIN_PASSWORD")
	TokenSweepInterval = sweepInterval
	return nil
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
