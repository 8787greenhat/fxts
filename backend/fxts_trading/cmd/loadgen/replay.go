package main

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

const replayTick = 100 * time.Millisecond

type replayQuoteTick struct {
	offset time.Duration
	quotes []wire.Quote
}

type quoteReplay struct {
	ticks    []replayQuoteTick
	duration time.Duration
}

func loadQuoteReplay(path string, from, to time.Duration) (*quoteReplay, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readQuoteReplay(f, from, to)
}

// readQuoteReplay groups all pairs at the same offset, even if rows in the CSV
// are not interleaved by time. The requested window includes from and excludes to.
func readQuoteReplay(input io.Reader, from, to time.Duration) (*quoteReplay, error) {
	if from < 0 || (to != 0 && to <= from) {
		return nil, fmt.Errorf("replay bounds require 0 <= from < to (or to = 0 for end of file)")
	}
	reader := csv.NewReader(input)
	header, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("read replay CSV header: %w", err)
	}
	header[0] = strings.TrimPrefix(header[0], "\uFEFF")
	if len(header) != 4 || strings.Join(header, ",") != "offset_ms,pair,bid,ask" {
		return nil, fmt.Errorf("replay CSV header must be offset_ms,pair,bid,ask")
	}

	groups := make(map[time.Duration][]wire.Quote)
	var end time.Duration
	const maxOffsetMS = int64(((1<<63 - 1) - replayTick) / time.Millisecond)
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read replay CSV: %w", err)
		}
		line, _ := reader.FieldPos(0)
		offsetMS, err := strconv.ParseInt(strings.TrimSpace(record[0]), 10, 64)
		if err != nil || offsetMS < 0 || offsetMS > maxOffsetMS {
			return nil, fmt.Errorf("replay CSV line %d: invalid offset_ms %q", line, record[0])
		}
		offset := time.Duration(offsetMS) * time.Millisecond
		end = max(end, offset+replayTick)
		if offset < from || (to != 0 && offset >= to) {
			continue
		}
		pair := strings.TrimSpace(record[1])
		if !wire.ValidSymbol(pair) {
			return nil, fmt.Errorf("replay CSV line %d: invalid pair %q", line, pair)
		}
		bid, bidErr := decimal.NewFromString(strings.TrimSpace(record[2]))
		ask, askErr := decimal.NewFromString(strings.TrimSpace(record[3]))
		if bidErr != nil || askErr != nil || !wire.NewAmount(bid).IsPositive() || ask.LessThan(bid) {
			return nil, fmt.Errorf("replay CSV line %d: expected positive bid and ask >= bid", line)
		}
		for _, quote := range groups[offset] {
			if quote.Symbol == pair {
				return nil, fmt.Errorf("replay CSV line %d: duplicate %s at %d ms", line, pair, offsetMS)
			}
		}
		groups[offset] = append(groups[offset], wire.Quote{
			Symbol: pair, Bid: wire.NewAmount(bid), Ask: wire.NewAmount(ask),
		})
	}
	if len(groups) == 0 {
		return nil, fmt.Errorf("replay CSV has no quotes in the requested window")
	}
	if to == 0 {
		to = end
	} else if to > end {
		return nil, fmt.Errorf("replay window ends at %s but the CSV ends at %s", to, end)
	}
	ticks := make([]replayQuoteTick, 0, len(groups))
	for offset, quotes := range groups {
		ticks = append(ticks, replayQuoteTick{offset: offset - from, quotes: quotes})
	}
	sort.Slice(ticks, func(i, j int) bool { return ticks[i].offset < ticks[j].offset })
	return &quoteReplay{ticks: ticks, duration: to - from}, nil
}

func (g *generator) publishReplayTick(ctx context.Context, start time.Time, tick replayQuoteTick) error {
	timer := time.NewTimer(time.Until(start.Add(tick.offset)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	batch := wire.QuoteBatch{Timestamp: time.Now().UnixNano(), Quotes: tick.quotes}
	raw, err := batch.Marshal()
	if err != nil {
		return fmt.Errorf("encode replay quote at %s: %w", tick.offset, err)
	}
	if err := g.producer.Produce(ctx, []broker.Message{{Topic: g.cfg.quotes, Value: raw}}); err != nil {
		return fmt.Errorf("publish replay quote at %s: %w", tick.offset, err)
	}
	return nil
}

func (g *generator) publishReplay(ctx context.Context, start time.Time, ticks []replayQuoteTick) error {
	for _, tick := range ticks {
		if err := g.publishReplayTick(ctx, start, tick); err != nil {
			return err
		}
	}
	return nil
}
