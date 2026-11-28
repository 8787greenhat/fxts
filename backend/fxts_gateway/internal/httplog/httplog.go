// Package httplog is the one log line this service writes per HTTP request, and the
// redaction that keeps a credential out of it.
//
// The logger itself is fxts_common's logger.L — the format, the level from
// LOG_LEVEL, the silence under `go test` are the same in all three services. What
// stays here is what only this service can know: which fields of its own request
// bodies are secrets, and the fact that this process is the only one in the family
// that takes a request body containing a password or a token.
//
// A stream is logged the same way as any other request: one line when its handler
// returns, which for an upgraded connection is when the socket closes. That is on
// purpose — a per-request line for a connection that stays open for an hour would
// be a line saying nothing about anything, and the stream's own story is in the
// hub's connect and disconnect lines.
package httplog

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// maxBodyLog caps how many bytes of a request body are rendered at DEBUG so a
// large payload cannot flood the logs.
const maxBodyLog = 4 << 10

// redactedValue replaces the value of any JSON body field listed in redactKeys.
const redactedValue = `"***"`

// redactKeys are credential and token fields whose values must never reach the
// logs, even at DEBUG.
var redactKeys = map[string]bool{
	"password":         true,
	"current_password": true,
	"new_password":     true,
	"access_token":     true,
	"refresh_token":    true,
}

// statusRecorder is how the line knows the status a handler actually wrote. The
// stdlib does not report it, and a wrapper that guessed 200 would make every
// failure look like a success in the one log an operator reads.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Wrap logs one line per request: method, path, status, duration.
func Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		logBody(r)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		logger.L.Info(r.Method+" "+r.URL.Path,
			"status", rec.status,
			"duration", time.Since(start),
		)
	})
}

// logBody renders the request body at DEBUG, then restores it so the handler can
// still read it. Multipart uploads are skipped to keep binary media out of the
// logs, and the rendered text is capped at maxBodyLog bytes.
func logBody(r *http.Request) {
	if !logger.L.Enabled(r.Context(), slog.LevelDebug) || r.Body == nil {
		return
	}
	if ct := r.Header.Get("Content-Type"); strings.HasPrefix(ct, "multipart/form-data") {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	rendered := redactBody(body)
	if len(rendered) > maxBodyLog {
		rendered = rendered[:maxBodyLog]
	}
	logger.L.Debug(r.Method+" "+r.URL.Path+" body", "bytes", len(body), "body", string(rendered))
}

// redactBody replaces the value of every redactKeys field in a JSON object body
// with `"***"`. Bodies that are not JSON objects are returned unchanged, since
// their secrets are already opaque to us.
func redactBody(body []byte) []byte {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return body
	}
	changed := false
	for key := range fields {
		if redactKeys[key] {
			fields[key] = json.RawMessage(redactedValue)
			changed = true
		}
	}
	if !changed {
		return body
	}
	out, err := json.Marshal(fields)
	if err != nil {
		return body
	}
	return out
}
