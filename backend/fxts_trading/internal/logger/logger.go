// Package logger provides the process-wide structured logger, sharing
// fxts_gateway's house style: one line per record,
//
//	2026-11-23T14:02:11.014+08:00 INFO batch.flush size=87 age=4.9ms
//
// It is silent under `go test` so unit tests stay readable.
package logger

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
)

// L is the process-wide logger. It is silent when running under `go test`.
var L = newLogger()

func newLogger() *slog.Logger {
	var w io.Writer = os.Stdout
	if testing.Testing() {
		w = io.Discard
	}
	return slog.New(&textHandler{w: w, level: levelFromEnv(), mu: &sync.Mutex{}})
}

// levelFromEnv reads LOG_LEVEL (debug|info|warn|error), defaulting to info.
func levelFromEnv() slog.Level {
	switch strings.ToLower(os.Getenv("LOG_LEVEL")) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// textHandler is a minimal slog.Handler rendering
// "<timestamp> <LEVEL> <message> key=value key=value".
//
// attrs are the values bound with WithAttrs, printed before the record's own.
// The Pulsar client binds context onto sub-loggers (topic, subscription,
// producer id), so dropping them would strip the only thing that identifies
// which of its connections a line came from.
type textHandler struct {
	w     io.Writer
	level slog.Leveler
	mu    *sync.Mutex
	attrs []slog.Attr
	// prefix is the dotted chain of WithGroup names, so keys print as
	// "job.topic=fx.orders" the way slog's group semantics expect.
	prefix string
}

func (h *textHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

func (h *textHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Time.Format("2006-01-02T15:04:05.000Z07:00"))
	b.WriteByte(' ')
	b.WriteString(r.Level.String())
	b.WriteByte(' ')
	b.WriteString(r.Message)
	for _, a := range h.attrs {
		writeAttr(&b, h.prefix, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		writeAttr(&b, h.prefix, a)
		return true
	})
	b.WriteByte('\n')

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := io.WriteString(h.w, b.String())
	return err
}

// WithAttrs returns a handler that prints attrs on every line it handles. A
// copy, so an existing logger keeps its own bindings; the mutex is shared,
// because the writers underneath are the same one.
func (h *textHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &next
}

// WithGroup prefixes every attribute of a child logger with group, which is
// what slog's With and WithGroup expect. Returning the handler unchanged would
// silently turn `slog.Group("job", ...)` into nothing at all.
func (h *textHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	next.prefix = h.prefix + name + "."
	return &next
}

// writeAttr renders one attribute under the handler's group chain. A group is
// rendered by prefixing its own name to everything inside it.
func writeAttr(b *strings.Builder, prefix string, a slog.Attr) {
	if a.Value.Kind() == slog.KindGroup {
		inner := prefix
		if a.Key != "" {
			inner = prefix + a.Key + "."
		}
		for _, ga := range a.Value.Group() {
			writeAttr(b, inner, ga)
		}
		return
	}
	b.WriteByte(' ')
	b.WriteString(prefix)
	b.WriteString(a.Key)
	b.WriteByte('=')
	b.WriteString(a.Value.String())
}
