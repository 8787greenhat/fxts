package logger

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

// The Pulsar client builds sub-loggers with fields (topic, subscription,
// producer id) and logs through them. If WithAttrs returned the handler
// unchanged, those lines would arrive with no way to tell which connection
// they came from.
func TestWithAttrsKeepsFieldsOnEveryLine(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	priced := base.With("topic", "fx.orders")

	base.Info("startup complete")
	priced.Info("Connected consumer")

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 lines, got %d: %q", len(lines), buf.String())
	}
	if strings.Contains(lines[0], "topic") {
		t.Errorf("the base logger inherited a sub-logger's field: %q", lines[0])
	}
	if !strings.Contains(lines[1], "topic=fx.orders") {
		t.Errorf("bound field missing: %q", lines[1])
	}
	if !strings.HasPrefix(lines[1], "2026-") {
		t.Errorf("line does not start with a timestamp: %q", lines[1])
	}
}

// Fields bound deeper in a chain survive, and the record's own attributes come
// after them, so a message reads "who then what".
func TestWithAttrsNests(t *testing.T) {
	var buf bytes.Buffer
	root := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	nested := root.With("topic", "fx.trades").With("producer_id", 7)
	nested.Warn("produce failed", slog.String("err", "timeout"))

	line := strings.TrimSuffix(buf.String(), "\n")
	got := strings.TrimPrefix(line, strings.SplitN(line, " ", 2)[0]+" WARN ")
	if want := "produce failed topic=fx.trades producer_id=7 err=timeout"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A group is not decoration: dropping the prefix would make `slog.Group("job",
// slog.String("topic", …))` print a bare topic=, indistinguishable from an
// unrelated attribute of the same name.
func TestWithGroupPrefixesKeys(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	base.WithGroup("job").Info("batch closed", slog.String("topic", "fx.orders"))

	line := strings.TrimSuffix(buf.String(), "\n")
	got := strings.TrimPrefix(line, strings.SplitN(line, " ", 2)[0]+" INFO ")
	if want := "batch closed job.topic=fx.orders"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A group passed as an attribute nests the same way, including a group inside
// a group.
func TestGroupAttrNests(t *testing.T) {
	var buf bytes.Buffer
	l := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	l.Info("flush", slog.Group("job", slog.String("topic", "fx.orders"),
		slog.Group("part", slog.Int("id", 3))))

	line := strings.TrimSuffix(buf.String(), "\n")
	got := strings.TrimPrefix(line, strings.SplitN(line, " ", 2)[0]+" INFO ")
	want := "flush job.topic=fx.orders job.part.id=3"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestLevelFromEnvFilters(t *testing.T) {
	var buf bytes.Buffer
	t.Setenv("LOG_LEVEL", "warn")
	l := slog.New(&textHandler{w: &buf, level: levelFromEnv(), mu: &sync.Mutex{}})
	l.Info("batch flushed")
	l.Warn("dead-letter publish failed")

	if strings.Contains(buf.String(), "batch flushed") {
		t.Errorf("info should be suppressed at warn: %q", buf.String())
	}
	if !strings.Contains(buf.String(), "dead-letter publish failed") {
		t.Errorf("warn missing: %q", buf.String())
	}
}
