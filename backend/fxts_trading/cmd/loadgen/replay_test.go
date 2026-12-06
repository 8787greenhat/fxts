package main

import (
	"strings"
	"testing"
	"time"
)

func TestReadQuoteReplayGroupsPricesAndRebasesWindow(t *testing.T) {
	input := "offset_ms,pair,bid,ask\n599900,KRMUSD,100,100.1\n600000,EURUSD,1.0123456789,1.0124\n600000,KRMUSD,100,100.1\n900000,KRMUSD,92,93\n1200000,KRMUSD,91,92\n"
	replay, err := readQuoteReplay(strings.NewReader(input), 10*time.Minute, 20*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if replay.duration != 10*time.Minute || len(replay.ticks) != 2 ||
		replay.ticks[0].offset != 0 || replay.ticks[1].offset != 5*time.Minute {
		t.Fatalf("unexpected replay window: %+v", replay)
	}
	first := replay.ticks[0].quotes
	if len(first) != 2 || first[1].Symbol != "KRMUSD" || first[0].Bid.String() != "1.0123456789" {
		t.Fatalf("unexpected first quote batch: %+v", first)
	}
}

func TestReadQuoteReplayRejectsDuplicatePairAtSameOffset(t *testing.T) {
	input := "offset_ms,pair,bid,ask\n0,KRMUSD,100,100.1\n0,KRMUSD,100,100.1\n"
	if _, err := readQuoteReplay(strings.NewReader(input), 0, 0); err == nil {
		t.Fatal("expected duplicate pair to be rejected")
	}
}

func TestReadQuoteReplayRejectsHeaderEncodedAsOneColumn(t *testing.T) {
	input := "\"offset_ms,pair,bid,ask\"\n0\n"
	if _, err := readQuoteReplay(strings.NewReader(input), 0, 0); err == nil || !strings.Contains(err.Error(), "header must") {
		t.Fatalf("expected a four-column CSV header error, got %v", err)
	}
}
