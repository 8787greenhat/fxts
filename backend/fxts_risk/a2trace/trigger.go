// Package a2trace records the first attempted force close per position.
package a2trace

import (
	"encoding/csv"
	"io"
	"strconv"
	"time"
	"uuid"
)

type Observation struct {
	OrderID   uuid.UUID
	At        time.Time
	QuoteNS   int64
	MarkSide  string
	MarkPrice string
}

// Recorder is written by the Risk decision loop. Flush after that loop stops.
type Recorder struct {
	csv  *csv.Writer
	seen map[uuid.UUID]struct{}
	err  error
}

func New(dst io.Writer) (*Recorder, error) {
	r := &Recorder{csv: csv.NewWriter(dst), seen: make(map[uuid.UUID]struct{})}
	err := r.csv.Write([]string{"order_id", "trigger_ns", "quote_ns", "mark_side", "mark_price"})
	return r, err
}

func (r *Recorder) Record(o Observation) {
	if _, exists := r.seen[o.OrderID]; exists || r.err != nil {
		return
	}
	r.seen[o.OrderID] = struct{}{}
	r.err = r.csv.Write([]string{
		o.OrderID.String(), strconv.FormatInt(o.At.UnixNano(), 10),
		strconv.FormatInt(o.QuoteNS, 10), o.MarkSide, o.MarkPrice,
	})
}

func (r *Recorder) Flush() error {
	r.csv.Flush()
	if r.err != nil {
		return r.err
	}
	return r.csv.Error()
}
