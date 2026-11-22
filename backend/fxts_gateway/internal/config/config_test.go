package config

import (
	"strings"
	"testing"
	"time"
)

const hexKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestLoad(t *testing.T) {
	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", strings.Repeat("f", 64))
	t.Setenv("DATABASE_URL", "postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable")
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("PORT", "9000")
	t.Setenv("DB_MAX_CONNS", "3")
	t.Setenv("ADMIN_USERNAME", "rootadmin")
	t.Setenv("ADMIN_PASSWORD", "admin-password-1")
	t.Setenv("TOKEN_SWEEP_INTERVAL", "30s")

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
}

func TestLoadDefaults(t *testing.T) {
	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", hexKey)
	t.Setenv("DATABASE_URL", "postgres://x@y/z")
	for _, name := range []string{"HOST", "PORT", "DB_MAX_CONNS", "ADMIN_USERNAME", "ADMIN_PASSWORD", "TOKEN_SWEEP_INTERVAL"} {
		t.Setenv(name, "")
	}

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
}

// TestLoadSweepIntervalOff pins the rule that an interval of 0 is a legal way to
// switch the purge worker off, rather than an error.
func TestLoadSweepIntervalOff(t *testing.T) {
	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", hexKey)
	t.Setenv("DATABASE_URL", "postgres://x@y/z")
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
	t.Setenv("JWT_KEY", hexKey)
	t.Setenv("JWT_REFRESH_KEY", hexKey)
	t.Setenv("DATABASE_URL", "postgres://x@y/z")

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
