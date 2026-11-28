// Package itest is the scaffolding an integration test needs: the rule that keeps it
// from running against nothing, the endpoints to reach real infrastructure with, and
// subscription names that cannot collide with another run.
//
// Integration tests in this family are build-tagged `integration` as well as gated
// on INTEGRATION, so an ordinary `go test ./...` never reaches for a broker:
//
//	INTEGRATION=1 go test -tags integration ./...
//
// The endpoints default to the ports fxts_trading's compose publishes, so a test run
// after `podman compose up` needs no environment at all.
package itest

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/env"
)

// Default endpoints, which are the ports fxts_trading's compose.yaml exposes.
const (
	DefaultKafkaBrokers = "127.0.0.1:9092"
	DefaultPulsarURL    = "pulsar://127.0.0.1:6650"
	// 8082, not 8080: that is where fxts_trading's compose maps the broker's admin
	// API, and 8080 is fxts_gateway's API port — a default that collided with a
	// gateway running on its own default port would fail for the wrong reason.
	DefaultPulsarAdmin = "http://127.0.0.1:8082"
)

// Enabled reports whether integration tests should run. Require is the first line of
// every one of them; a test table that wants to skip a whole group of cases, or a
// TestMain that wants to say what it skipped once, asks the same question without a
// *testing.T to skip with.
func Enabled() bool { return os.Getenv("INTEGRATION") == "1" }

// Require skips unless INTEGRATION=1. It is the first line of every integration test,
// because a test that reaches for a broker that is not there fails with a connection
// error someone has to read, where skipping says what was missing.
func Require(t *testing.T) {
	t.Helper()
	if !Enabled() {
		t.Skip("integration test: set INTEGRATION=1 to run against real infrastructure")
	}
}

// Brokers returns the Kafka bootstrap list.
func Brokers(t *testing.T) []string {
	t.Helper()
	Require(t)
	list, err := env.CSV("KAFKA_BROKERS")
	if err != nil {
		t.Fatalf("KAFKA_BROKERS: %v", err)
	}
	if len(list) == 0 {
		list = strings.Split(DefaultKafkaBrokers, ",")
	}
	return list
}

// Pulsar returns the broker endpoint and its admin endpoint. Both are required for
// the same reason they are required at startup: the admin API is the only way to ask
// whether a topic exists or how far behind a subscription is.
func Pulsar(t *testing.T) (url, adminURL string) {
	t.Helper()
	Require(t)
	return env.String("PULSAR_URL", DefaultPulsarURL), env.String("PULSAR_ADMIN_URL", DefaultPulsarAdmin)
}

// Topic returns a topic name from the environment, or the contract's own name when
// the test is running against the default stack.
func Topic(t *testing.T, name, fallback string) string {
	t.Helper()
	Require(t)
	return env.String(name, fallback)
}

// Name returns a subscription, group or instance name that no other run will use.
// Tests that share a group with a previous run inherit its offsets, which reads as a
// consumer that never received anything.
func Name(prefix string) string {
	return prefix + "-" + uuid.NewV7().String()
}

// Deadline returns a context bounded for one test's worth of broker round trips,
// already cancelled if the test finishes first. A publish and a receive take
// milliseconds; the budget is for the connection, the metadata lookup and the
// subscription join, which are not.
func Deadline(t *testing.T, budget time.Duration) (context.Context, func()) {
	t.Helper()
	Require(t)
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	t.Cleanup(cancel)
	return ctx, cancel
}

// Poll returns a context for a receive loop and the deadline's absolute time, so a
// test can report what it was waiting for when nothing arrived.
func Poll(t *testing.T, budget time.Duration) (context.Context, func(), time.Time) {
	t.Helper()
	ctx, cancel := Deadline(t, budget)
	return ctx, cancel, time.Now().Add(budget)
}
