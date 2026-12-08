package main

import (
	"strings"
	"testing"
	"time"
)

func TestReadReplayPreservesAbsoluteOffsetsAndGroupsPairs(t *testing.T) {
	const csv = "offset_ms,pair,bid,ask\n899900,KRMUSD,100,100.03\n900000,KRMUSD,92,92.3\n900000,EURUSD,1,1.01\n900100,KRMUSD,91,91.3\n"
	ticks, err := readReplay(strings.NewReader(csv), 15*time.Minute, 15*time.Minute+100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(ticks) != 1 || ticks[0].offset != 15*time.Minute || len(ticks[0].quotes) != 2 ||
		ticks[0].quotes[0].Ask.String() != "92.3" {
		t.Fatalf("wrong replay: %+v", ticks)
	}
}

func TestReadReplayRejectsDuplicatePairAndMissingKRM(t *testing.T) {
	for _, rows := range []string{
		"0,KRMUSD,92,92.3\n0,KRMUSD,92,92.3\n",
		"0,EURUSD,1,1.1\n",
		"0,KRMUSD,92.3,92\n",
		"0,KRMUSD,92,92.3\n200,KRMUSD,92,92.3\n",
	} {
		if _, err := readReplay(strings.NewReader("offset_ms,pair,bid,ask\n"+rows), 0, time.Second); err == nil {
			t.Fatalf("accepted invalid tape %q", rows)
		}
	}
}
