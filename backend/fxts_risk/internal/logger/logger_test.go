package logger

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// The risk engine's readable line is the tick summary, and it is only readable if
// the fields bound for one job ride along on every line that job produces. If
// WithAttrs returned the handler unchanged, a close's log line would name no
// partition and no topic.
func TestWithAttrsKeepsFieldsOnEveryLine(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	job := base.With("topic", "fx.trades", "partition", 3)

	base.Info("riskd starting")
	job.Info("close refused", "code", "QUOTE_STALE")

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 lines, got %d: %q", len(lines), buf.String())
	}
	if strings.Contains(lines[0], "topic") {
		t.Errorf("the base logger inherited a sub-logger's field: %q", lines[0])
	}
	if !strings.Contains(lines[1], "topic=fx.trades") || !strings.Contains(lines[1], "partition=3") {
		t.Errorf("bound fields missing from the sub-logger's line: %q", lines[1])
	}
	if !strings.HasPrefix(lines[1], "2026-") && !strings.Contains(lines[1], " INFO ") {
		t.Errorf("line is not timestamp, level, message: %q", lines[1])
	}
}

// Bound fields come first and the record's own attributes after, so a line reads
// who produced it then what happened, which is the order a person scanning a log
// needs.
func TestWithAttrsNests(t *testing.T) {
	var buf bytes.Buffer
	root := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	nested := root.With("topic", "fx.quotes").With("batch", 7)
	nested.Warn("quote batch discarded", slog.String("reason", "clock ahead of ours"))

	line := strings.TrimSuffix(buf.String(), "\n")
	got := strings.TrimPrefix(line, strings.SplitN(line, " ", 2)[0]+" WARN ")
	if want := "quote batch discarded topic=fx.quotes batch=7 reason=clock ahead of ours"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A group is not decoration: dropping the prefix would make
// `slog.Group("job", slog.String("topic", …))` print a bare topic=,
// indistinguishable from an unrelated attribute of the same name.
func TestWithGroupPrefixesKeys(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	base.WithGroup("job").Info("batch applied", slog.String("topic", "fx.trades"))

	line := buf.String()
	if !strings.Contains(line, "job.topic=fx.trades") {
		t.Errorf("group prefix missing: %q", line)
	}
	if strings.Contains(line, " topic=fx.trades") {
		t.Errorf("the group name should be part of the key: %q", line)
	}
}

// An empty group name is not a prefix of ".", which would print keys as
// ".topic=fx.trades" and break the grep someone runs to find them.
func TestAnEmptyGroupNameChangesNothing(t *testing.T) {
	var buf bytes.Buffer
	h := &textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}}
	if got := h.WithGroup(""); got != h {
		t.Error("WithGroup(\"\") returned a new handler instead of the same one")
	}
	slog.New(h.WithGroup("")).Info("x", "k", "v")
	if !strings.Contains(buf.String(), " k=v") {
		t.Errorf("an empty group renamed the key: %q", buf.String())
	}
}

// A nested group is the shape the engine logs: a job group inside a pass group.
// Rendering only the outermost prefix would collapse two different things into one
// namespace.
func TestGroupsNest(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})
	base.WithGroup("pass").WithGroup("job").Info("applied", "msgs", 4)

	line := buf.String()
	if !strings.Contains(line, "pass.job.msgs=4") {
		t.Errorf("nested group prefixes lost: %q", line)
	}
}

// The level is set from LOG_LEVEL, and it filters before anything is formatted: a
// debug build of the risk engine logs every quote batch, which is thousands of
// lines a minute that nobody reads at INFO.
func TestLevelFromEnv(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want slog.Level
	}{
		{"", slog.LevelInfo},
		{"debug", slog.LevelDebug},
		{"DEBUG", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"error", slog.LevelError},
		{"  ", slog.LevelInfo},
		{"verbose", slog.LevelInfo},
	} {
		t.Setenv("LOG_LEVEL", tc.env)
		if got := levelFromEnv(); got != tc.want {
			t.Errorf("LOG_LEVEL=%q gave %v, want %v", tc.env, got, tc.want)
		}
	}
}

// An unrecognised level is INFO rather than a default that silences errors: a typo
// in an env file must not hide the reason a close was refused.
func TestAnUnknownLevelIsInfoNotSilence(t *testing.T) {
	var buf bytes.Buffer
	t.Setenv("LOG_LEVEL", "quiet")

	h := &textHandler{w: &buf, level: levelFromEnv(), mu: &sync.Mutex{}}
	if err := h.Handle(context.Background(), slog.NewRecord(time.Now(), slog.LevelError, "close publish failed", 0)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if !strings.Contains(buf.String(), "ERROR close publish failed") {
		t.Errorf("an unknown LOG_LEVEL silenced errors: %q", buf.String())
	}
}

// Below the configured level nothing reaches the writer. slog.Logger asks Enabled
// first, which is where a debug build's per-quote line stops costing anything: the
// record is never formatted and never written.
func TestLevelsFilter(t *testing.T) {
	var buf bytes.Buffer
	warn := slog.New(&textHandler{w: &buf, level: slog.LevelWarn, mu: &sync.Mutex{}})

	for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
		switch level {
		case slog.LevelDebug, slog.LevelInfo:
			warn.Log(context.Background(), level, "quote applied")
		default:
			warn.Log(context.Background(), level, "close publish failed")
		}
	}

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("want the two at-or-above WARN lines only, got %d: %q", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "WARN close publish failed") || !strings.Contains(lines[1], "ERROR close publish failed") {
		t.Errorf("the wrong records got through: %q", buf.String())
	}
}

// Every goroutine shares one writer: the evaluation loop, the two consumers and
// the debug server all log through L. Without the mutex their lines interleave
// inside one record, which is how a log becomes unreadable at exactly the moment
// several things are going wrong.
func TestConcurrentWritesDoNotInterleave(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(&textHandler{w: &buf, level: slog.LevelInfo, mu: &sync.Mutex{}})

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				base.Info("risk.evaluate", "tick", n, "seq", j)
			}
		}(i)
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 32*20 {
		t.Fatalf("want %d lines, got %d", 32*20, len(lines))
	}
	for _, line := range lines {
		if strings.Count(line, "risk.evaluate") != 1 {
			t.Errorf("two records share a line: %q", line)
		}
		if !strings.Contains(line, "tick=") || !strings.Contains(line, "seq=") {
			t.Errorf("attributes truncated mid-line: %q", line)
		}
	}
}

// Unit tests stay silent by construction: this package's own output would be
// written to the same stream `go test` reports on, and a risk engine that logs per
// quote makes a failing test unreadable.
func TestTheProcessLoggerIsSilentUnderTest(t *testing.T) {
	if !testing.Testing() {
		t.Fatal("this test only means something under go test")
	}
	h, ok := L.Handler().(*textHandler)
	if !ok {
		t.Fatalf("L uses %T, not this package's handler", L.Handler())
	}
	if h.w != io.Discard {
		t.Errorf("L writes to %T under go test; tests should produce no log output", h.w)
	}
}
