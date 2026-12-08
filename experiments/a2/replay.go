package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

type tick struct {
	offset time.Duration
	quotes []wire.Quote
}

func readReplay(src io.Reader, from, to time.Duration) ([]tick, error) {
	r := csv.NewReader(src)
	header, err := r.Read()
	if err != nil || !slices.Equal(header, []string{"offset_ms", "pair", "bid", "ask"}) {
		return nil, errors.New("replay header must be offset_ms,pair,bid,ask")
	}
	var ticks []tick
	have := map[string]bool{}
	for line := 2; ; line++ {
		row, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		ms, err := strconv.ParseInt(row[0], 10, 64)
		if err != nil || ms < 0 || ms > time.Hour.Milliseconds() {
			return nil, fmt.Errorf("line %d: invalid offset", line)
		}
		offset := time.Duration(ms) * time.Millisecond
		if offset < from || offset >= to {
			continue
		}
		if len(ticks) == 0 || ticks[len(ticks)-1].offset != offset {
			ticks = append(ticks, tick{offset: offset})
			clear(have)
		}
		if have[row[1]] {
			return nil, fmt.Errorf("line %d: duplicate pair %s", line, row[1])
		}
		bid, bidErr := wire.ParseJSON([]byte(row[2]))
		ask, askErr := wire.ParseJSON([]byte(row[3]))
		if bidErr != nil || askErr != nil || !bid.IsPositive() || ask.LessThan(bid) {
			return nil, fmt.Errorf("line %d: invalid bid/ask", line)
		}
		have[row[1]] = true
		t := &ticks[len(ticks)-1]
		t.quotes = append(t.quotes, wire.Quote{Symbol: row[1], Bid: wire.NewAmount(bid), Ask: wire.NewAmount(ask)})
	}
	if len(ticks) == 0 || to-from != time.Duration(len(ticks))*100*time.Millisecond {
		return nil, errors.New("replay window must contain every 100 ms tick")
	}
	for i, t := range ticks {
		if t.offset != from+time.Duration(i)*100*time.Millisecond ||
			!slices.ContainsFunc(t.quotes, func(q wire.Quote) bool { return q.Symbol == "KRMUSD" }) {
			return nil, fmt.Errorf("replay missing expected KRMUSD tick at %s", from+time.Duration(i)*100*time.Millisecond)
		}
	}
	return ticks, nil
}
